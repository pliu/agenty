"""Content-free turn measurements and ordered, best-effort coordinator delivery."""

import asyncio
from collections import Counter, defaultdict
import logging

from aiohttp import ClientError, ClientSession, ClientTimeout


_TOOLS = {
    "Bash": "shell", "commandExecution": "shell", "Read": "read", "Write": "write",
    "Edit": "edit", "MultiEdit": "edit", "NotebookEdit": "edit", "fileChange": "edit",
    "Grep": "search", "Glob": "search", "WebSearch": "web", "WebFetch": "web",
    "webSearch": "web", "mcpToolCall": "mcp", "Agent": "agent", "Task": "agent",
    "collabAgentToolCall": "agent", "AskUserQuestion": "question", "ExitPlanMode": "plan",
}


ERRORS = ("authentication", "billing", "rate_limit", "timeout", "transport", "server", "process", "request")


class TurnMetrics:
    def __init__(self, model=None):
        self.model = model or "unknown"
        self.total_cost_usd = None
        self.usage_partial = False
        self.finalized = False
        self.tokens = defaultdict(Counter)
        self.errors = set()
        self.tools = []
        self.open_tools = {}

    def tool_start(self, key, name):
        tool = "mcp" if name.startswith("mcp__") else _TOOLS.get(name, "other")
        self.open_tools.setdefault(key, tool)

    def tool_end(self, key, outcome):
        tool = self.open_tools.pop(key, None)
        if tool is not None and len(self.tools) < 2048:
            self.tools.append({"tool": tool, "outcome": outcome})

    def failure_category(self):
        for category in ERRORS:
            if category in self.errors:
                return category
        return "other"

    def report(self, turn_id, outcome):
        for key in list(self.open_tools):
            self.tool_end(key, "interrupted")
        if outcome == "failed" and not self.errors:
            self.errors.add("other")
        return {
            "turn_id": turn_id, "model": self.model, "outcome": outcome,
            "total_cost_usd": self.total_cost_usd,
            **({"usage_partial": True} if self.usage_partial else {}),
            "tokens": {model: dict(counts) for model, counts in self.tokens.items()}, "tools": self.tools, "errors": sorted(self.errors),
        }


class TurnReports:
    """Allow late usage for the previous turn while preserving report order."""

    def __init__(self, submit, previous_turn_id):
        self.submit = submit
        self.previous_turn_id = previous_turn_id
        self.pending = None
        self.timer = None

    def finish(self, metrics, turn_id, outcome, grace=0):
        self.flush()
        report = metrics.report(turn_id, outcome)
        report["previous_turn_id"] = self.previous_turn_id
        self.previous_turn_id = turn_id
        if not grace:
            metrics.finalized = True
            self.submit(report)
            return
        self.pending = (metrics, report)
        self.timer = asyncio.get_running_loop().call_later(grace, self.flush)

    def flush(self):
        if self.pending is None:
            return
        self.timer.cancel()
        metrics, report = self.pending
        self.timer = self.pending = None
        metrics.finalized = True
        report["tokens"] = {model: dict(counts) for model, counts in metrics.tokens.items()}
        if metrics.usage_partial:
            report["usage_partial"] = True
        self.submit(report)


class Reporter:
    """One FIFO sender per worker. Reporting never blocks a turn or retries a prompt."""

    def __init__(self, url, run_id, worker_id):
        self.url = url
        self.run_id = run_id
        self.worker_id = worker_id
        self.queue = asyncio.Queue(maxsize=64)
        self.task = None

    def submit(self, report):
        if not self.url:
            return
        try:
            self.queue.put_nowait(dict(report, run_id=self.run_id, worker_id=self.worker_id))
        except asyncio.QueueFull:
            logging.warning("Turn metrics queue full, dropping report")
            return
        if self.task is None or self.task.done():
            self.task = asyncio.create_task(self._send())

    async def _send(self):
        async with ClientSession(timeout=ClientTimeout(total=1)) as client:
            while True:
                data = await self.queue.get()
                for delay in (0, .15, .4):
                    await asyncio.sleep(delay)
                    try:
                        async with client.post(self.url, json=data, allow_redirects=False) as response:
                            if response.status == 204:
                                break
                    except (ClientError, TimeoutError):
                        pass
                else:
                    logging.warning("Could not deliver turn metrics")
                self.queue.task_done()

    async def close(self):
        if self.task:
            try:
                await asyncio.wait_for(self.queue.join(), timeout=4)
            except TimeoutError:
                logging.warning("Timed out flushing turn metrics")
            finally:
                self.task.cancel()
                await asyncio.gather(self.task, return_exceptions=True)
