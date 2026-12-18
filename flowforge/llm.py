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

# U5: Manual cost override table (USD per 1M input/output tokens)
COST_OVERRIDES: dict[str, tuple[float, float]] = {}


def set_cost_override(model_prefix: str, input_per_1m: float, output_per_1m: float) -> None:
    COST_OVERRIDES[model_prefix.strip().lower()] = (float(input_per_1m), float(output_per_1m))


def estimate_cost_usd(
    provider: str,
    model: str,
    prompt_tokens: int,
    completion_tokens: int,
    *,
    cost_overrides: dict[str, tuple[float, float]] | None = None,
) -> float:
    if provider == "ollama":
        return 0.0
    m = (model or "").lower()
    # 1. Explicit override table wins
    overrides = {**COST_OVERRIDES, **(cost_overrides or {})}
    for prefix, (in_rate, out_rate) in overrides.items():
        if prefix in m:
            return round((prompt_tokens * in_rate + completion_tokens * out_rate) / 1_000_000.0, 6)
    # 2. LiteLLM cost map when installed
    try:
        import litellm  # type: ignore

        mc = getattr(litellm, "model_cost", {}) or {}
        info = mc.get(model) or mc.get(f"{provider}/{model}")
        if isinstance(info, dict):
            in_tok = float(info.get("input_cost_per_token") or 0.0)
            out_tok = float(info.get("output_cost_per_token") or 0.0)
            if in_tok > 0 or out_tok > 0:
                return round(prompt_tokens * in_tok + completion_tokens * out_tok, 6)
    except Exception:
        pass
    # 3. Built-in fallback rates
    for prefix, (in_rate, out_rate) in _PRICING_PER_1M.items():
        if prefix in m:
            return round((prompt_tokens * in_rate + completion_tokens * out_rate) / 1_000_000.0, 6)
    return 0.0


def _litellm_model_name(provider: str, model: str) -> str:
    if "/" in model:
        return model
    if provider in ("bedrock", "groq", "ollama", "anthropic", "gemini"):
        return f"{provider}/{model}"
    return model


async def _call_via_litellm(
    *,
    provider: str,
    model: str,
    messages: list[dict[str, Any]],
    api_key: str = "",
    base_url: str = "",
    timeout_s: float = 60.0,
) -> dict[str, Any]:
    """U5: Call any provider supported by LiteLLM (including AWS Bedrock SigV4, Azure, Groq, Anthropic, OpenAI, Gemini, Ollama)."""
    try:
        import litellm  # type: ignore
    except ImportError as exc:
        raise ImportError(
            "litellm is not installed. Run `pip install litellm` (or use direct providers: ollama, gemini, anthropic, openai, azure_openai)."
        ) from exc

    t0 = time.perf_counter()
    full_model = _litellm_model_name(provider, model)
    kwargs: dict[str, Any] = {
        "model": full_model,
        "messages": messages,
        "timeout": timeout_s,
    }
    if api_key:
        kwargs["api_key"] = api_key
    if base_url:
        kwargs["api_base"] = base_url

    resp = await litellm.acompletion(**kwargs)
    choice = resp.choices[0] if hasattr(resp, "choices") else resp["choices"][0]
    msg = choice.message if hasattr(choice, "message") else choice["message"]
    text = (msg.content if hasattr(msg, "content") else msg.get("content") or "").strip()

    usage_obj = getattr(resp, "usage", None) if not isinstance(resp, dict) else resp.get("usage")
    if isinstance(usage_obj, dict):
        p_tok = int(usage_obj.get("prompt_tokens") or 0)
        c_tok = int(usage_obj.get("completion_tokens") or 0)
    else:
        p_tok = int(getattr(usage_obj, "prompt_tokens", 0) or 0)
        c_tok = int(getattr(usage_obj, "completion_tokens", 0) or 0)

    latency_ms = round((time.perf_counter() - t0) * 1000, 1)
    cost_usd = estimate_cost_usd(provider, full_model, p_tok, c_tok)
    if cost_usd == 0.0 and provider != "ollama":
        try:
            cost_usd = round(float(litellm.completion_cost(completion_response=resp) or 0.0), 6)
        except Exception:
            pass
    return {
        "text": text,
        "provider": provider,
        "model": full_model,
        "model_used": full_model,
        "usage": {
            "provider": provider,
            "model": full_model,
            "prompt_tokens": p_tok,
            "completion_tokens": c_tok,
            "total_tokens": p_tok + c_tok,
            "cost_usd": cost_usd,
            "latency_ms": latency_ms,
        },
    }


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

    if prov in ("litellm", "bedrock", "groq"):
        msgs = ([{"role": "system", "content": system_prompt}] if system_prompt else []) + [{"role": "user", "content": user_prompt}]
        return await _call_via_litellm(
            provider=prov,
            model=mdl,
            messages=msgs,
            api_key=key,
            base_url=base_url,
            timeout_s=timeout_s,
        )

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
        "model_used": f"{prov}/{mdl}",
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


def parse_fallback_specs(raw: Any) -> list[dict[str, str]]:
    """Parse fallback model specs from a JSON list or comma-separated 'provider/model' string."""
    import json as _json

    if not raw:
        return []
    if isinstance(raw, str):
        s = raw.strip()
        if not s:
            return []
        if s.startswith("["):
            try:
                raw = _json.loads(s)
            except ValueError:
                raw = [x.strip() for x in s.split(",") if x.strip()]
        else:
            raw = [x.strip() for x in s.split(",") if x.strip()]
    out: list[dict[str, str]] = []
    if isinstance(raw, list):
        for entry in raw:
            if isinstance(entry, dict) and entry.get("model"):
                out.append(
                    {
                        "provider": str(entry.get("provider") or "litellm"),
                        "model": str(entry["model"]),
                        "api_key": str(entry.get("api_key") or ""),
                        "base_url": str(entry.get("base_url") or ""),
                    }
                )
            elif isinstance(entry, str) and entry.strip():
                part = entry.strip()
                if "/" in part:
                    p, m = part.split("/", 1)
                    out.append({"provider": p.strip(), "model": m.strip(), "api_key": "", "base_url": ""})
                else:
                    out.append({"provider": "litellm", "model": part, "api_key": "", "base_url": ""})
    return out


async def call_llm_with_fallbacks(
    *,
    provider: str,
    model: str,
    user_prompt: str,
    system_prompt: str = "",
    api_key: str = "",
    base_url: str = "",
    fallback_models: Any = None,
    timeout_s: float = 60.0,
) -> dict[str, Any]:
    """U5: Try primary model, then ordered fallbacks; always record model_used and attempted_models."""
    candidates = [{"provider": provider, "model": model, "api_key": api_key, "base_url": base_url}]
    for fb in parse_fallback_specs(fallback_models):
        candidates.append(
            {
                "provider": fb["provider"],
                "model": fb["model"],
                "api_key": fb["api_key"] or api_key,
                "base_url": fb["base_url"] or ("" if fb["provider"] != provider else base_url),
            }
        )

    attempted: list[dict[str, str]] = []
    last_exc: Exception | None = None
    for idx, cand in enumerate(candidates):
        try:
            res = await call_llm_unified(
                provider=cand["provider"],
                model=cand["model"],
                user_prompt=user_prompt,
                system_prompt=system_prompt,
                api_key=cand["api_key"],
                base_url=cand["base_url"],
                timeout_s=timeout_s,
            )
            res["fallback_used"] = idx > 0
            res["attempted_models"] = attempted + [{"provider": cand["provider"], "model": cand["model"], "status": "ok"}]
            res["model_used"] = res.get("model_used") or f"{cand['provider']}/{cand['model']}"
            return res
        except Exception as exc:
            last_exc = exc
            attempted.append({"provider": cand["provider"], "model": cand["model"], "status": f"error: {type(exc).__name__}: {exc}"})

    raise RuntimeError(f"All LLM candidates failed ({len(attempted)} tried): {last_exc}") from last_exc


async def call_llm_with_tools(
    *,
    provider: str,
    model: str,
    messages: list[dict[str, Any]],
    tools: list[dict[str, Any]],
    system_prompt: str = "",
    api_key: str = "",
    base_url: str = "",
    timeout_s: float = 60.0,
) -> dict[str, Any]:
    """A3: Native multi-provider function-calling request returning normalized text + tool_calls + usage."""
    import json as _json

    prov = (provider or "ollama").strip().lower()
    mdl = (model or "llama3.2").strip()
    key = (api_key or "").strip()
    if prov != "ollama" and not key:
        raise ValueError(
            f"Provider '{prov}' requires an API key (use {{{{ $secret.KEY }}}} or switch provider to 'ollama' for free local models)."
        )

    oai_tools = [
        {
            "type": "function",
            "function": {
                "name": t["name"],
                "description": t.get("description", ""),
                "parameters": t.get("parameters") or {"type": "object", "properties": {}},
            },
        }
        for t in tools
    ]

    t0 = time.perf_counter()
    prompt_tokens = 0
    completion_tokens = 0
    text = ""
    tool_calls: list[dict[str, Any]] = []

    async with httpx.AsyncClient(timeout=timeout_s) as client:
        if prov == "ollama":
            root = (base_url or "http://127.0.0.1:11434").rstrip("/")
            msgs = ([{"role": "system", "content": system_prompt}] if system_prompt else []) + messages
            payload: dict[str, Any] = {"model": mdl, "messages": msgs, "stream": False}
            if oai_tools:
                payload["tools"] = oai_tools
            resp = await client.post(f"{root}/api/chat", json=payload)
            resp.raise_for_status()
            data = resp.json()
            msg = data.get("message") or {}
            text = str(msg.get("content") or "").strip()
            for idx, tc in enumerate(msg.get("tool_calls") or []):
                fn = tc.get("function") or {}
                args = fn.get("arguments") or {}
                if isinstance(args, str):
                    try:
                        args = _json.loads(args)
                    except ValueError:
                        args = {"raw": args}
                tool_calls.append({"id": tc.get("id") or f"tc_{idx}", "name": fn.get("name", ""), "arguments": args})
            prompt_tokens = int(data.get("prompt_eval_count") or 0)
            completion_tokens = int(data.get("eval_count") or 0)

        elif prov == "anthropic":
            root = (base_url or "https://api.anthropic.com").rstrip("/")
            anth_tools = [
                {
                    "name": t["name"],
                    "description": t.get("description", ""),
                    "input_schema": t.get("parameters") or {"type": "object", "properties": {}},
                }
                for t in tools
            ]
            anth_msgs = [
                {"role": "assistant" if m["role"] == "assistant" else "user", "content": str(m.get("content") or "")}
                for m in messages
            ]
            body: dict[str, Any] = {"model": mdl, "max_tokens": 2048, "messages": anth_msgs}
            if system_prompt:
                body["system"] = system_prompt
            if anth_tools:
                body["tools"] = anth_tools
            resp = await client.post(
                f"{root}/v1/messages",
                headers={"x-api-key": key, "anthropic-version": "2023-06-01", "Content-Type": "application/json"},
                json=body,
            )
            resp.raise_for_status()
            data = resp.json()
            parts: list[str] = []
            for blk in data.get("content") or []:
                if blk.get("type") == "text":
                    parts.append(str(blk.get("text") or ""))
                elif blk.get("type") == "tool_use":
                    tool_calls.append(
                        {"id": blk.get("id") or f"tc_{len(tool_calls)}", "name": blk.get("name", ""), "arguments": blk.get("input") or {}}
                    )
            text = "\n".join(parts).strip()
            um = data.get("usage") or {}
            prompt_tokens = int(um.get("input_tokens") or 0)
            completion_tokens = int(um.get("output_tokens") or 0)

        elif prov == "gemini":
            url = f"https://generativelanguage.googleapis.com/v1beta/models/{mdl}:generateContent"
            contents = [
                {
                    "role": "model" if m["role"] == "assistant" else "user",
                    "parts": [{"text": str(m.get("content") or "")}],
                }
                for m in messages
            ]
            g_payload: dict[str, Any] = {"contents": contents}
            if system_prompt:
                g_payload["systemInstruction"] = {"parts": [{"text": system_prompt}]}
            if tools:
                g_payload["tools"] = [
                    {
                        "functionDeclarations": [
                            {
                                "name": t["name"],
                                "description": t.get("description", ""),
                                "parameters": t.get("parameters") or {"type": "object", "properties": {}},
                            }
                            for t in tools
                        ]
                    }
                ]
            resp = await client.post(url, headers={"x-goog-api-key": key}, json=g_payload)
            resp.raise_for_status()
            data = resp.json()
            cand_parts = (((data.get("candidates") or [{}])[0].get("content") or {}).get("parts")) or []
            tparts: list[str] = []
            for idx, p in enumerate(cand_parts):
                if "text" in p:
                    tparts.append(str(p["text"]))
                if "functionCall" in p:
                    fc = p["functionCall"]
                    tool_calls.append({"id": f"gc_{idx}", "name": fc.get("name", ""), "arguments": fc.get("args") or {}})
            text = "\n".join(tparts).strip()
            um = data.get("usageMetadata") or {}
            prompt_tokens = int(um.get("promptTokenCount") or 0)
            completion_tokens = int(um.get("candidatesTokenCount") or 0)

        else:
            # openai / azure_openai / openai_compatible
            if prov == "azure_openai":
                if not base_url:
                    raise ValueError("Azure OpenAI requires base_url")
                url = base_url
                headers = {"api-key": key}
            else:
                root = (base_url or "https://api.openai.com/v1").rstrip("/")
                url = f"{root}/chat/completions"
                headers = {"Authorization": f"Bearer {key}"}
            msgs = ([{"role": "system", "content": system_prompt}] if system_prompt else []) + messages
            req_body: dict[str, Any] = {"model": mdl, "messages": msgs}
            if oai_tools:
                req_body["tools"] = oai_tools
            resp = await client.post(url, headers=headers, json=req_body)
            resp.raise_for_status()
            data = resp.json()
            msg = ((data.get("choices") or [{}])[0].get("message")) or {}
            text = str(msg.get("content") or "").strip()
            for idx, tc in enumerate(msg.get("tool_calls") or []):
                fn = tc.get("function") or {}
                args = fn.get("arguments") or {}
                if isinstance(args, str):
                    try:
                        args = _json.loads(args)
                    except ValueError:
                        args = {"raw": args}
                tool_calls.append({"id": tc.get("id") or f"tc_{idx}", "name": fn.get("name", ""), "arguments": args})
            um = data.get("usage") or {}
            prompt_tokens = int(um.get("prompt_tokens") or 0)
            completion_tokens = int(um.get("completion_tokens") or 0)

    latency_ms = round((time.perf_counter() - t0) * 1000, 1)
    total_tokens = prompt_tokens + completion_tokens
    cost_usd = estimate_cost_usd(prov, mdl, prompt_tokens, completion_tokens)
    return {
        "text": text,
        "tool_calls": tool_calls,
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
