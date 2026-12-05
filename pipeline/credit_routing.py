"""Credit-backed, role-specific routes with bounded cross-provider fallback."""
from __future__ import annotations

import copy
import json
import os
import threading
import time
from collections.abc import Callable
from typing import Any

import httpx

from pipeline.claude import ClaudeRoutingClient, claude_schema, shared_circuit, validate_constraints
from pipeline.llm import GeminiResult, generate_validated_json
from pipeline.openrouter import _restore_optional_fields, json_schema, retry_after_seconds

# (provider, model, reasoning effort, input/output/cached dollars per million)
PROFILES = {
    "luna": ("openai", "gpt-6-luna", "high", (.1, .5, .01)),
    "haiku": ("anthropic", "claude-haiku-5-5", "high", (.1, .5, .01)),
    "terra": ("openai", "gpt-6.1-terra", "high", (1., 5., .05)),
    "terra-medium": ("openai", "gpt-6.1-terra", "medium", (1., 5., .05)),
    "sonnet": ("anthropic", "claude-sonnet-5-5", "high", (2., 10., .1)),
}
_GATES: dict[tuple[str, int], threading.BoundedSemaphore] = {}
_GATE_LOCK = threading.Lock()


def normalized_usage(raw: dict, profile: str) -> dict:
    provider, model, _, rates = PROFILES[profile]
    usage = raw["usage"]

    def count(obj: dict, key: str, default: int | None = 0) -> int:
        value = obj.get(key, default)
        if type(value) is not int or value < 0:
            raise ValueError(f"Invalid token usage: {key}")
        return value

    incoming = count(usage, "input_tokens", None)
    outgoing = count(usage, "output_tokens", None)
    input_rate, output_rate, cache_rate = rates
    if provider == "openai":
        details = usage.get("input_tokens_details") or {}
        cached = count(details, "cached_tokens")
        writes = count(details, "cache_write_tokens")
        long_writes = count(details.get("cache_write_tokens_details") or {}, "ttl_12h_tokens")
        thinking = count(usage.get("output_tokens_details") or {}, "reasoning_tokens")
        if long_writes > writes or cached + writes > incoming:
            raise ValueError("Inconsistent cache token usage")
        if incoming > 272000:
            input_rate *= 2
            cache_rate *= 2
            output_rate *= 1.5
        cost = ((incoming - cached - writes) * input_rate + cached * cache_rate
                + (writes - long_writes) * input_rate * 1.25 + long_writes * input_rate * 2.5
                + outgoing * output_rate)
    else:
        cached = count(usage, "cache_read_input_tokens")
        writes = count(usage, "cache_creation_input_tokens")
        long_writes = count(usage.get("cache_creation") or {}, "ephemeral_1h_input_tokens")
        thinking = count(usage.get("output_tokens_details") or {}, "thinking_tokens")
        if long_writes > writes:
            raise ValueError("Inconsistent cache token usage")
        cost = (incoming * input_rate + cached * cache_rate + (writes - long_writes) * input_rate * 1.25
                + long_writes * input_rate * 2 + outgoing * output_rate)
        incoming += cached + writes
        if model == "claude-haiku-5-5" and incoming > 100000:
            cost *= 5
    if thinking > outgoing:
        raise ValueError("Inconsistent reasoning token usage")
    return {"model": raw.get("model", model), "promptTokenCount": incoming,
            "candidatesTokenCount": outgoing - thinking, "thoughtsTokenCount": thinking,
            "cachedContentTokenCount": cached, "serviceTier": "standard", "costUsd": cost / 1e6}


class CreditRoutingClient:
    def __init__(
        self, fallback: Any, settings: dict[str, Any], *, role: str = "digest",
        progress: Callable[[str], None] | None = None, transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.fallback, self.settings, self.role, self.progress = fallback, settings, role, progress
        self.model = fallback.model
        self.models = getattr(fallback, "models", (fallback.model,))
        self.keys = {"openai": os.environ.get("OPENAI_API_KEY", ""),
                     "anthropic": os.environ.get("ANTHROPIC_API_KEY") or os.environ.get("CLAUDE_API_KEY", "")}
        self.http = httpx.Client(transport=transport, timeout=httpx.Timeout(
            settings.get("timeout_seconds", 120), connect=15), trust_env=False)

    def for_role(self, role: str) -> CreditRoutingClient:
        view = copy.copy(self)
        view.role = role
        return view

    def close(self) -> None:
        self.http.close()
        self.fallback.close()

    def __enter__(self) -> CreditRoutingClient:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def generate_json(self, **kwargs: Any) -> GeminiResult:
        return self._generate(None, kwargs)

    def generate_validated_json(self, validator: Callable, **kwargs: Any) -> GeminiResult:
        return self._generate(validator, kwargs)

    def _generate(self, validator: Callable | None, kwargs: dict[str, Any]) -> GeminiResult:
        attempts = []
        for profile in self.settings["routes"].get(self.role, self.settings["routes"]["default"]):
            provider, model, _, _ = PROFILES[profile]
            key = self.keys[provider]
            circuit = shared_circuit("credits:" + key + model)
            account = shared_circuit("credits:account:" + key)
            if not key or not circuit.available() or not account.available():
                continue
            slots = int(self.settings.get("max_in_flight_per_provider", 6))
            with _GATE_LOCK:
                gate = _GATES.setdefault((provider, slots), threading.BoundedSemaphore(slots))
            # Queued workers recheck cooldown after admission; no outage stampede.
            if not gate.acquire(timeout=self.settings.get("queue_timeout_seconds", 30)):
                continue
            result = None
            try:
                if not circuit.available() or not account.available():
                    continue
                result = self._request(profile, kwargs)
                if validator:
                    validator(result.payload)
                return ClaudeRoutingClient._account(result, attempts)
            except (httpx.HTTPError, ValueError, RuntimeError, KeyError, TypeError, AttributeError) as exc:
                result = result or getattr(exc, "llm_result", None)
                if result is not None:
                    attempts.append({"model": result.model, "usage": result.usage})
                if isinstance(exc, httpx.HTTPError):
                    status = exc.response.status_code if isinstance(exc, httpx.HTTPStatusError) else None
                    delay = self.settings.get("cooldown_seconds", 60)
                    if isinstance(exc, httpx.HTTPStatusError):
                        delay = max(delay, retry_after_seconds(exc.response))
                    if status in {401, 402, 403}:
                        account.fail(max(delay, self.settings.get("account_cooldown_seconds", 3600)))
                    else:
                        circuit.fail(delay)
                if self.progress:
                    self.progress(f"{model} {self.role}: {type(exc).__name__}; trying next route")
            finally:
                gate.release()
        try:
            result = (generate_validated_json(self.fallback, validator, **kwargs) if validator
                      else self.fallback.generate_json(**kwargs))
        except Exception as exc:
            if rejected := getattr(exc, "llm_result", None):
                exc.llm_result = ClaudeRoutingClient._account(rejected, attempts)
            else:
                exc.routing_attempts = [*attempts, *getattr(exc, "routing_attempts", [])]
            raise
        return ClaudeRoutingClient._account(result, attempts)

    def _request(self, profile: str, kwargs: dict[str, Any]) -> GeminiResult:
        from pipeline.free_routing import validate_shape

        provider, model, effort, _ = PROFILES[profile]
        schema = kwargs["response_schema"]
        limit = self.settings.get("max_output_tokens", 16384)
        if provider == "openai":
            url = "https://api.openai.com/v1/responses"
            headers = {"Authorization": "Bearer " + self.keys[provider]}
            body = {"model": model, "instructions": kwargs["system_instruction"], "input": kwargs["prompt"],
                    "reasoning": {"effort": effort}, "max_output_tokens": limit, "store": False,
                    "text": {"format": {"type": "json_schema", "name": "result", "strict": True,
                                        "schema": json_schema(schema)}}}
        else:
            url = "https://api.anthropic.com/v1/messages"
            headers = {"x-api-key": self.keys[provider], "anthropic-version": "2023-06-01"}
            body = {"model": model, "system": kwargs["system_instruction"], "max_tokens": limit,
                    "messages": [{"role": "user", "content": kwargs["prompt"]}], "thinking": {"type": "adaptive"},
                    "output_config": {"effort": effort, "format": {"type": "json_schema",
                                                                        "schema": claude_schema(schema)}}}
        started = time.monotonic()
        response = self.http.post(url, headers=headers, json=body,
                                  timeout=kwargs.get("timeout_seconds") or self.settings.get("timeout_seconds", 120))
        response.raise_for_status()
        raw = response.json()
        usage = normalized_usage(raw, profile)
        result = GeminiResult({}, raw.get("model", model), round((time.monotonic() - started) * 1000), usage)
        try:
            complete = (raw.get("status") == "completed" if provider == "openai"
                        else raw.get("stop_reason") == "end_turn")
            if raw.get("model") != model or not complete:
                raise ValueError("Unexpected model or incomplete response")
            blocks = ([b for item in raw.get("output", []) for b in item.get("content", [])]
                      if provider == "openai" else raw.get("content", []))
            payload = json.loads("".join(b["text"] for b in blocks if b.get("type") in {"text", "output_text"}))
            payload = _restore_optional_fields(payload, schema)
            result = GeminiResult(payload, result.model, result.elapsed_ms, usage)
            validate_shape(payload, schema)
            validate_constraints(payload, schema)
        except (ValueError, TypeError, KeyError, AttributeError) as exc:
            exc.llm_result = result
            raise
        return result
