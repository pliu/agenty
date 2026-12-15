"""Pending approvals and questions for a single worker."""

import asyncio
from uuid import uuid4


class UnknownRequest(Exception):
    pass


def validate_answer(item, body):
    if item["kind"] == "approval":
        if not isinstance(body.get("allow"), bool):
            raise ValueError("Expected boolean allow")
        return {"allow": body["allow"]}
    answers = body.get("answers")
    if not isinstance(answers, dict):
        raise ValueError("Expected answers by question ID")
    selected = {}
    for question in item["questions"]:
        key = question["id"]
        values = answers.get(key)
        if not isinstance(values, list) or not values or not all(isinstance(value, str) for value in values):
            raise ValueError("Expected an array of strings for each question ID")
        selected[key] = values
    return {"answers": selected}


class Inputs:
    def __init__(self, emit, waiting):
        self._pending = {}
        self._emit = emit
        self._waiting = waiting

    def requests(self):
        return [item for item, future in self._pending.values() if not future.done()]

    async def ask(self, turn_id, kind, details):
        request_id = str(uuid4())
        item = {**details, "id": request_id, "kind": kind, "turn_id": turn_id}
        future = asyncio.get_running_loop().create_future()
        self._emit("input.requested", item)
        self._pending[request_id] = (item, future)
        self._waiting(True)
        try:
            return await future
        finally:
            if request_id in self._pending:
                self._cancel(request_id)

    def _cancel(self, request_id):
        item, future = self._pending.pop(request_id)
        future.cancel()
        self._waiting(bool(self._pending))
        self._emit("input.resolved", {"id": request_id, "turn_id": item["turn_id"], "status": "cancelled"})

    def cancel_turn(self, turn_id):
        for request_id, (item, _) in tuple(self._pending.items()):
            if item["turn_id"] == turn_id:
                self._cancel(request_id)

    def answer(self, request_id, body):
        pending = self._pending.get(request_id)
        if not pending or pending[1].done():
            raise UnknownRequest("No pending request with that ID")
        item, future = pending
        response = validate_answer(item, body)
        # Persist the answer before releasing the provider.
        self._emit("input.resolved", {
            "id": request_id, "turn_id": item["turn_id"], "status": "answered", "response": response,
        })
        del self._pending[request_id]
        self._waiting(bool(self._pending))
        future.set_result(response)
