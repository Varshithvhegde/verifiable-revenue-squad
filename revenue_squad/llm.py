from __future__ import annotations

import json
import os
from collections.abc import Callable
from typing import Any

from .models import LLMUsage

# Conservative USD pricing per 1M tokens: (input_per_1m, output_per_1m)
MODEL_PRICING_PER_1M: dict[str, tuple[float, float]] = {
    "gpt-6-luna": (0.10, 0.50),
    "gpt-4o-mini": (0.15, 0.60),
    "gpt-4o": (2.50, 10.00),
    "gpt-4.1-mini": (0.40, 1.60),
    "gpt-4.1": (2.00, 8.00),
    "o4-mini": (1.10, 4.40),
}
DEFAULT_PRICING_PER_1M: tuple[float, float] = (2.50, 10.00)


class BudgetExceededError(RuntimeError):
    """Raised when execution exceeds configured step or USD cost limits."""


def _lookup_pricing(model: str) -> tuple[float, float]:
    normalized = (model or "").strip().lower()
    if normalized in MODEL_PRICING_PER_1M:
        return MODEL_PRICING_PER_1M[normalized]
    for prefix in sorted(MODEL_PRICING_PER_1M, key=len, reverse=True):
        if normalized.startswith(prefix):
            return MODEL_PRICING_PER_1M[prefix]
    return DEFAULT_PRICING_PER_1M


def _extract_attr_or_key(obj: Any, key: str, default: Any = None) -> Any:
    if obj is None:
        return default
    if isinstance(obj, dict):
        return obj.get(key, default)
    return getattr(obj, key, default)


def _strip_json_fences(raw: str) -> str:
    text = raw.strip()
    if text.startswith("```"):
        lines = text.splitlines()
        if lines and lines[0].startswith("```"):
            lines = lines[1:]
        if lines and lines[-1].strip() == "```":
            lines = lines[:-1]
        text = "\n".join(lines).strip()
    return text


class BudgetTracker:
    """Tracks bounded execution steps, token counts, and estimated USD cost."""

    def __init__(
        self,
        max_steps: int = 25,
        max_cost_usd: float = 0.50,
        model: str = "gpt-6-luna",
    ) -> None:
        self.max_steps = int(max_steps)
        self.max_cost_usd = float(max_cost_usd)
        self.model = model
        self.llm_calls = 0
        self.prompt_tokens = 0
        self.completion_tokens = 0
        self.total_tokens = 0
        self.estimated_cost_usd = 0.0
        self.steps_used = 0
        self.step_history: list[str] = []

    def record_step(self, label: str = "") -> None:
        self.steps_used += 1
        if label:
            self.step_history.append(label)
        if self.steps_used > self.max_steps:
            raise BudgetExceededError(
                f"Step budget exceeded ({self.steps_used} > {self.max_steps}) at step {label!r}"
            )
        if self.estimated_cost_usd > self.max_cost_usd:
            raise BudgetExceededError(
                f"Cost budget exceeded (${self.estimated_cost_usd:.6f} > ${self.max_cost_usd:.6f})"
            )

    def record_usage(self, usage_obj: Any) -> None:
        self.llm_calls += 1
        prompt = int(_extract_attr_or_key(usage_obj, "prompt_tokens", 0) or 0)
        completion = int(_extract_attr_or_key(usage_obj, "completion_tokens", 0) or 0)
        total = int(_extract_attr_or_key(usage_obj, "total_tokens", prompt + completion) or (prompt + completion))

        in_rate, out_rate = _lookup_pricing(self.model)
        call_cost = (prompt / 1_000_000.0) * in_rate + (completion / 1_000_000.0) * out_rate

        self.prompt_tokens += prompt
        self.completion_tokens += completion
        self.total_tokens += total
        self.estimated_cost_usd = round(self.estimated_cost_usd + call_cost, 8)

        if self.estimated_cost_usd > self.max_cost_usd:
            raise BudgetExceededError(
                f"Cost budget exceeded (${self.estimated_cost_usd:.6f} > ${self.max_cost_usd:.6f})"
            )

    def summary(self) -> LLMUsage:
        return LLMUsage(
            llm_calls=self.llm_calls,
            prompt_tokens=self.prompt_tokens,
            completion_tokens=self.completion_tokens,
            total_tokens=self.total_tokens,
            estimated_cost_usd=self.estimated_cost_usd,
            steps_used=self.steps_used,
        )


class OpenAIJsonClient:
    """Thin bounded wrapper around OpenAI Chat Completions with JSON + tool-calling."""

    def __init__(
        self,
        api_key: str | None = None,
        model: str | None = None,
        client: Any = None,
        disabled: bool = False,
    ) -> None:
        self.api_key = (os.getenv("OPENAI_API_KEY", "") if api_key is None else api_key).strip()
        resolved_model = (os.getenv("OPENAI_MODEL", "") if model is None else model).strip()
        self.model = resolved_model or "gpt-6-luna"
        self.disabled = bool(disabled)
        self._client = client

    def is_enabled(self) -> bool:
        return not self.disabled and (self._client is not None or bool(self.api_key))

    def _get_client(self) -> Any:
        if self._client is None:
            if not self.api_key:
                raise RuntimeError("OPENAI_API_KEY is not configured")
            from openai import OpenAI

            self._client = OpenAI(api_key=self.api_key)
        return self._client

    def run_tool_loop(
        self,
        system_prompt: str,
        user_prompt: str,
        tools: list[dict[str, Any]],
        tool_handlers: dict[str, Callable[..., Any]],
        tracker: BudgetTracker,
        max_turns: int = 5,
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        if not self.is_enabled():
            raise RuntimeError("OpenAIJsonClient is disabled or missing OPENAI_API_KEY")

        client = self._get_client()
        messages: list[dict[str, Any]] = [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt},
        ]
        logged_tool_calls: list[dict[str, Any]] = []

        for turn in range(max_turns):
            tracker.record_step(f"llm_turn_{turn + 1}")
            request_kwargs: dict[str, Any] = {
                "model": self.model,
                "messages": messages,
                "response_format": {"type": "json_object"},
            }
            if self.model.strip().lower().startswith(("gpt-6", "gpt-5")):
                # gpt-5/gpt-6 models reject /v1/chat/completions tool calls unless reasoning_effort is 'none'.
                request_kwargs["reasoning_effort"] = "none"
            if tools:
                request_kwargs["tools"] = tools
                request_kwargs["tool_choice"] = "auto"

            response = client.chat.completions.create(**request_kwargs)
            tracker.record_usage(_extract_attr_or_key(response, "usage", None))

            choices = _extract_attr_or_key(response, "choices", [])
            if not choices:
                raise RuntimeError("LLM returned no choices")
            message = _extract_attr_or_key(choices[0], "message", None)
            if message is None:
                raise RuntimeError("LLM choice returned no message")

            tool_calls = _extract_attr_or_key(message, "tool_calls", None) or []
            if not tool_calls:
                content = _extract_attr_or_key(message, "content", None) or "{}"
                parsed = json.loads(_strip_json_fences(str(content)))
                if not isinstance(parsed, dict):
                    raise ValueError("LLM response JSON must be an object")
                return parsed, logged_tool_calls

            serialized_tool_calls: list[dict[str, Any]] = []
            for tc in tool_calls:
                tc_id = str(_extract_attr_or_key(tc, "id", ""))
                tc_type = str(_extract_attr_or_key(tc, "type", "function") or "function")
                fn_obj = _extract_attr_or_key(tc, "function", None)
                fn_name = str(_extract_attr_or_key(fn_obj, "name", ""))
                raw_args = _extract_attr_or_key(fn_obj, "arguments", "{}") or "{}"
                serialized_tool_calls.append(
                    {
                        "id": tc_id,
                        "type": tc_type,
                        "function": {"name": fn_name, "arguments": raw_args},
                    }
                )

            messages.append(
                {
                    "role": "assistant",
                    "content": _extract_attr_or_key(message, "content", None),
                    "tool_calls": serialized_tool_calls,
                }
            )

            for tc_serialized in serialized_tool_calls:
                tc_id = tc_serialized["id"]
                fn_name = tc_serialized["function"]["name"]
                raw_args = tc_serialized["function"]["arguments"]
                try:
                    parsed_args = json.loads(raw_args) if isinstance(raw_args, str) else dict(raw_args)
                    if not isinstance(parsed_args, dict):
                        parsed_args = {"value": parsed_args}
                except json.JSONDecodeError as exc:
                    result: Any = {"error": f"Invalid JSON arguments: {exc}"}
                    parsed_args = {"raw": raw_args}
                else:
                    handler = tool_handlers.get(fn_name)
                    if handler is None:
                        result = {"error": f"Unknown tool: {fn_name}"}
                    else:
                        try:
                            result = handler(**parsed_args)
                        except Exception as exc:  # noqa: BLE001
                            result = {"error": f"Tool execution failed: {exc}"}

                logged_tool_calls.append(
                    {
                        "turn": turn + 1,
                        "tool": fn_name,
                        "arguments": parsed_args,
                        "result": result,
                    }
                )
                messages.append(
                    {
                        "role": "tool",
                        "tool_call_id": tc_id,
                        "content": json.dumps(result, default=str),
                    }
                )

        raise RuntimeError(f"LLM tool loop exceeded max_turns={max_turns} without a final JSON response")
