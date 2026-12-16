"""Send turn writes to the coordinator and verify their receipts."""

import asyncio
import json
from uuid import uuid4

from aiohttp import ClientError, ClientSession, ClientTimeout


class HistoryUnavailable(Exception):
    pass


class WorkerChanged(HistoryUnavailable):
    """The coordinator no longer recognizes this run or pod."""


class TurnConflict(Exception):
    code = "turn_conflict"


class CoordinatorHistory:
    def __init__(self, url, worker_id):
        self.url = url
        self.worker_id = worker_id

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
                        if response.status == 409:
                            raise WorkerChanged("Worker identity changed")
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
