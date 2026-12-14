"""Content-free turn measurements and ordered, best-effort coordinator delivery."""

import asyncio
from collections import Counter, defaultdict
import logging
import time

from aiohttp import ClientError, ClientSession, ClientTimeout


_TOOLS = {
    "Bash": "shell", "commandExecution": "shell", "Read": "read", "Write": "write",
    "Edit": "edit", "MultiEdit": "edit", "NotebookEdit": "edit", "fileChange": "edit",
    "Grep": "search", "Glob": "search", "WebSearch": "web", "WebFetch": "web",
    "webSearch": "web", "mcpToolCall": "mcp", "Agent": "agent", "Task": "agent",
    "collabAgentToolCall": "agent", "AskUserQuestion": "question", "ExitPlanMode": "plan",
}


class TurnMetrics:
    def __init__(self, model=None):
        self.model = model or "unknown"
        self.started = time.monotonic()
        self.paused = None
        self.first = None
        self.total_cost_usd = None
        self.tokens = defaultdict(Counter)
        self.errors = set()
        self.tools = []
        self.open_tools = {}

    def elapsed(self):
        now = self.paused if self.paused is not None else time.monotonic()
        return max(0.0, now - self.started)

    def waiting(self, pending):
        # Parallel approval requests share a single interval.
        if pending and self.paused is None:
            self.paused = time.monotonic()
        elif not pending and self.paused is not None:
            self.started += time.monotonic() - self.paused
            self.paused = None

    def text(self):
        if self.first is None:
            self.first = self.elapsed()

    def tool_start(self, key, name):
        tool = "mcp" if name.startswith("mcp__") else _TOOLS.get(name, "other")
        self.open_tools.setdefault(key, (tool, self.elapsed()))

    def tool_end(self, key, outcome):
        opened = self.open_tools.pop(key, None)
        if opened and len(self.tools) < 2048:
            tool, start = opened
            self.tools.append({"tool": tool, "outcome": outcome, "duration": max(0.0, self.elapsed() - start)})

    def failure_category(self):
        for category in ("authentication", "billing", "rate_limit", "timeout", "transport", "server", "process", "request"):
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
            "duration": max(self.elapsed(), self.first or 0), "first": self.first,
            "total_cost_usd": self.total_cost_usd,
            "tokens": dict(self.tokens), "tools": self.tools, "errors": sorted(self.errors),
        }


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
