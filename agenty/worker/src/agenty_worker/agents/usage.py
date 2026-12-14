"""Convert provider usage snapshots into non-overlapping, per-turn deltas."""

from collections import Counter
import math


def _counts(raw, fields):
    if not isinstance(raw, dict):
        return Counter()
    return Counter({kind: raw[key] for kind, key in fields.items()
                    if type(raw.get(key)) is int and raw[key] > 0})


_CLAUDE = {"input": "inputTokens", "output": "outputTokens",
           "cache_read": "cacheReadInputTokens", "cache_write": "cacheCreationInputTokens"}
_STEP = {"input": "input_tokens", "output": "output_tokens",
         "cache_read": "cache_read_input_tokens", "cache_write": "cache_creation_input_tokens"}
_CODEX = {"input": "inputTokens", "output": "outputTokens", "cache_read": "cachedInputTokens",
          "cache_write": "cacheWriteInputTokens", "reasoning": "reasoningOutputTokens"}


class ClaudeUsage:
    def __init__(self, resumed):
        self.previous = None if resumed else {}
        self.steps = {}

    def assistant(self, metrics, message):
        if message.model and not message.model.startswith("<"):
            if not message.parent_tool_use_id:
                metrics.model = message.model
            if getattr(message, "message_id", None) and message.usage:
                # One model response can generate multiple tool blocks with the same ID.
                self.steps[message.message_id] = (message.model, _counts(message.usage, _STEP))
        if message.error:
            metrics.errors.add({
                "rate_limit": "rate_limit", "authentication_failed": "authentication",
                "billing_error": "billing", "server_error": "server", "invalid_request": "request",
            }.get(message.error, "other"))

    def result(self, metrics, result):
        total = getattr(result, "total_cost_usd", None)
        if isinstance(total, (float, int)) and math.isfinite(total) and total >= 0:
            metrics.total_cost_usd = total
        by_model = getattr(result, "model_usage", None) or {}
        current = {name: _counts(val, _CLAUDE) for name, val in by_model.items()}
        # model_usage includes restored history. On the first resumed turn we only
        # know the current assistant messages and the per-turn usage field.
        if current and self.previous is not None:
            for name, counts in current.items():
                delta = counts - self.previous.get(name, Counter())
                if delta:
                    metrics.tokens[name].update(delta)
        elif self.steps:
            for name, counts in self.steps.values():
                metrics.tokens[name].update(counts)
        elif result.usage:
            metrics.tokens[metrics.model].update(_counts(result.usage, _STEP))
        self.previous = current or None
        self.steps.clear()
        if result.is_error and getattr(result, "api_error_status", None):
            metrics.errors.add(http_error(result.api_error_status))


def http_error(status):
    if status == 429:
        return "rate_limit"
    if status in (401, 403):
        return "authentication"
    if status in (408, 504):
        return "timeout"
    if status and status >= 500:
        return "server"
    return "request"


def codex_error(error):
    if not isinstance(error, dict):
        return "other"
    info = error.get("codexErrorInfo")
    if isinstance(info, dict):
        for detail in info.values():
            if isinstance(detail, dict) and detail.get("httpStatusCode"):
                return http_error(detail["httpStatusCode"])
        return "transport"
    return {
        "rateLimitExceeded": "rate_limit", "usageLimitExceeded": "rate_limit",
        "unauthorized": "authentication", "apiKeySpendLimitExceeded": "billing",
        "serverOverloaded": "server", "internalServerError": "server", "badRequest": "request",
    }.get(info, "other")


class CodexUsage:
    def __init__(self):
        self.previous = None
        self.observed = False

    def start_turn(self):
        if not self.observed:
            # A missing turn must not be charged to the next model.
            self.previous = None
        self.observed = False

    def update(self, snapshot, metrics):
        if not isinstance(snapshot, dict) or not isinstance(snapshot.get("total"), dict):
            return
        raw = snapshot["total"]
        if not any(key in raw for key in ("inputTokens", "outputTokens")):
            return
        if any(type(raw[key]) is not int or raw[key] < 0 for key in _CODEX.values() if key in raw):
            return
        total = _counts(raw, _CODEX)
        if self.previous and any(_CODEX[k] not in raw for k in self.previous):
            # Partial totals must not discard the last reliable baseline.
            return
        if total["cache_read"] + total["cache_write"] > total["input"] or total["reasoning"] > total["output"]:
            return
        self.observed = True
        previous, self.previous = self.previous, total
        if metrics is None:
            return
        if previous is None or any(total[k] < previous[k] for k in previous):
            # The thread might predate this worker, or its counters may have reset.
            delta = _counts(snapshot.get("last"), _CODEX)
        else:
            delta = total - previous
        last = snapshot.get("last")
        if not delta and isinstance(last, dict) and all(
            type(last.get(k)) is int and last[k] == 0 for k in ("inputTokens", "outputTokens")
        ) and not _counts(last, _CODEX):
            # Preserve an explicit zero through Counter filtering. Absence of a
            # snapshot or an empty object is insufficient evidence of zero.
            metrics.tokens[metrics.model].update({"input": 0, "output": 0})
        if delta:
            delta["input"] = max(0, delta["input"] - delta["cache_read"] - delta["cache_write"])
            delta["output"] = max(0, delta["output"] - delta["reasoning"])
            metrics.tokens[metrics.model].update(+delta)
