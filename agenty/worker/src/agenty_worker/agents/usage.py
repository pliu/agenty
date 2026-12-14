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
    if isinstance(status, int) and status >= 500:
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
    }.get(info, "other") if isinstance(info, str) else "other"


class CodexUsage:
    def __init__(self, prior=None):
        self.previous = prior.previous if prior and prior.observed else None
        self.uncertain = False
        self.observed = False

    def update(self, snapshot, metrics):
        def reject():
            self.uncertain = True
            if metrics is not None:
                metrics.usage_partial = True

        raw = snapshot.get("total") if isinstance(snapshot, dict) else None
        if not _valid_snapshot(raw):
            return reject()
        total = _counts(raw, _CODEX)
        previous = self.previous
        if previous and any(_CODEX[k] not in raw for k in previous):
            return reject()
        last = snapshot.get("last")
        if previous is None or any(total[k] < previous[k] for k in previous):
            # A resumed thread may have usage from a different process.
            if not _valid_snapshot(last) or any(v > total[k] for k, v in _counts(last, _CODEX).items()):
                # The total is still a useful baseline for future deltas.
                self.previous, self.observed = total, True
                return reject()
            delta = _counts(last, _CODEX)
        else:
            delta = total - previous
        if not _consistent(delta):
            return reject()
        self.observed = True
        self.previous = total
        if metrics is None:
            return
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


def _consistent(counts):
    return (counts["cache_read"] + counts["cache_write"] <= counts["input"]
            and counts["reasoning"] <= counts["output"])


def _valid_snapshot(raw):
    return (isinstance(raw, dict) and ("inputTokens" in raw or "outputTokens" in raw)
            and all(type(raw[k]) is int and raw[k] >= 0 for k in _CODEX.values() if k in raw)
            and _consistent(_counts(raw, _CODEX)))


class TurnUsage:
    """Keep late usage attributable until the previous report is frozen."""

    def __init__(self):
        self.active = False
        self.completed_turn = self.completed_metrics = self.completed_usage = None

    def start(self, metrics):
        self.active = True
        self.current = CodexUsage(self.completed_usage)
        metrics.usage_partial = bool(self.completed_usage and self.completed_usage.uncertain)

    def complete(self, turn, metrics):
        self.active = False
        self.completed_turn, self.completed_metrics, self.completed_usage = turn, metrics, self.current

    def update(self, turn, snapshot, metrics):
        if turn == self.completed_turn:
            self.late_usage(snapshot, metrics)
        elif self.active:
            self.current.update(snapshot, metrics)

    def late_usage(self, snapshot, metrics):
        # Each thread total belongs to its tagged turn. A late update may
        # move the next baseline only before that turn has observed usage.
        old = self.completed_usage
        before = old.previous
        pending = not self.completed_metrics.finalized
        overlap = self.active and self.current.observed
        old.update(snapshot, self.completed_metrics if pending and not overlap else None)
        if old.previous == before:
            return
        if self.active and not self.current.observed:
            self.current.previous = old.previous
        if not pending or overlap:
            # An earlier report has already left, or the delta may overlap.
            # Carry the uncertainty to the next report.
            old.uncertain = True
            if self.active:
                metrics.usage_partial = True
