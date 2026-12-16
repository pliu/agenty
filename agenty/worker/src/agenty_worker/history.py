"""Durable coordinator receipts and a process-local standalone implementation."""

import asyncio
from datetime import datetime, timezone
import json
from uuid import uuid4

from aiohttp import ClientError, ClientSession, ClientTimeout


class HistoryUnavailable(Exception):
    pass


class TurnConflict(Exception):
    code = "turn_conflict"


class CoordinatorHistory:
    def __init__(self, url, worker_id):
        self.url = url
        self.worker_id = worker_id

    def snapshot(self):
        # The API adds the transcript to the worker's live checkpoint.
        return {}

    async def _write(self, **fields):
        # Keep the exact same attempt ID across retries, even after a lost reply.
        body = json.dumps(dict(fields, worker_id=self.worker_id), ensure_ascii=False).encode()
        async with ClientSession(timeout=ClientTimeout(total=2)) as client:
            for delay in (0, 0.1, 0.4):
                await asyncio.sleep(delay)
                try:
                    async with client.post(self.url, data=body, headers={"Content-Type": "application/json"},
                                           allow_redirects=False) as response:
                        if response.status == 200:
                            receipt = await response.json()
                            if (isinstance(receipt, dict) and type(receipt.get("turn_id")) is int
                                    and type(receipt.get("dispatch")) is bool and "status" in receipt):
                                return receipt
                            break
                        if response.status == 422:
                            raise TurnConflict("Conflicting turn receipt")
                        if 400 <= response.status < 500:
                            break
                except (ClientError, TimeoutError, ValueError):
                    pass
        raise HistoryUnavailable("Coordinator did not acknowledge history")

    async def admit(self, run_id, text, key, lookup_only):
        attempt = uuid4().hex
        return await self._write(run_id=run_id, prompt=text, key=key or attempt,
                                 attempt=attempt, lookup_only=lookup_only)

    async def finish(self, run_id, turn_id, result):
        receipt = await self._write(run_id=run_id, turn_id=turn_id, status=result["status"],
                                    reply=result["result"] or "", failure=result.get("failure", ""))
        if receipt.get("turn_id") != turn_id or receipt.get("status") != result["status"]:
            raise HistoryUnavailable("Invalid completion receipt")


class MemoryHistory:
    """Standalone workers have no coordinator and retain turns for this process only."""

    def __init__(self):
        self.turns = {}
        self.keys = {}

    async def admit(self, run_id, text, key, lookup_only):
        if key and key in self.keys:
            turn_id = self.keys[key]
            turn = self.turns[turn_id]
            if turn["prompt"] != text:
                raise TurnConflict("Idempotency key reused with different text")
            return {"turn_id": turn_id, "status": turn["status"], "dispatch": False}
        if lookup_only:
            return {"turn_id": 0}
        turn_id = len(self.turns) + 1
        if key:
            self.keys[key] = turn_id
        self.turns[turn_id] = dict(prompt=text, run_id=run_id, status="running", result=None,
                                   started_at=datetime.now(timezone.utc).isoformat())
        return {"turn_id": turn_id, "status": "running", "dispatch": True}

    async def finish(self, run_id, turn_id, result):
        self.turns[turn_id].update(result)

    def snapshot(self):
        messages = []
        for tid, turn in self.turns.items():
            common = dict(run_id=turn["run_id"], turn_id=tid, started_at=turn["started_at"])
            messages.append(dict(common, id=f"{tid}:user", role="user", text=turn["prompt"]))
            messages.append(dict(common, id=f"{tid}:assistant", role="assistant", text=turn["result"] or "",
                                 status=turn["status"]))
            if "failure" in turn:
                messages[-1]["failure"] = turn["failure"]
        return {"messages": messages}
