import asyncio
from collections import deque
from contextlib import suppress
import hmac
import json
import logging
import os
from pathlib import Path
from uuid import uuid4

from aiohttp import web

from agents import PROVIDERS
from history import History


class Worker:
    def __init__(self, provider, model, history):
        self.provider = provider
        self.agent = PROVIDERS[provider](self, model)
        self.history = history
        self.state = "starting"
        self.turn_id = None
        self.events = deque()
        self.event_bytes = 0
        self.subscribers = set()
        self.pending = {}

    def emit(self, kind, data):
        event_id = self.history.event_id + 1
        if self.turn_id is not None and "turn_id" not in data:
            data = {**data, "turn_id": self.turn_id}
        frame = f"id: {event_id}\nevent: {kind}\ndata: {json.dumps(data)}\n\n".encode()
        if len(frame) > 256 * 1024:
            if kind == "turn.completed":
                status = {key: data[key] for key in ("status", "turn_id") if key in data}
                frame = f"id: {event_id}\nevent: {kind}\ndata: {json.dumps(status)}\n\n".encode()
            else:
                frame = (f"id: {event_id}\nevent: agent.error\n"
                         'data: {"message":"Agent event exceeded the stream size limit"}\n\n').encode()
        self.history.record(event_id, kind, data)
        self.events.append((event_id, frame))
        self.event_bytes += len(frame)
        while len(self.events) > 512 or self.event_bytes > 1024 * 1024:
            _, expired = self.events.popleft()
            self.event_bytes -= len(expired)
        for queue in tuple(self.subscribers):
            if queue.full():
                self.disconnect(queue)
            else:
                queue.put_nowait(frame)

    def start_turn(self, text):
        turn_id = self.history.event_id + 1
        self.emit("turn.started", {"turn_id": turn_id, "text": text})
        self.turn_id = turn_id
        self.state = "running"
        return turn_id

    def disconnect(self, queue):
        self.subscribers.discard(queue)
        while not queue.empty():
            queue.get_nowait()
        queue.put_nowait(None)

    def ready(self):
        self.state = "ready"
        self.emit("session.ready", {"provider": self.provider})

    def complete(self, result):
        if self.state == "running":
            self.emit("turn.completed", result)
            self.turn_id = None
            self.state = "ready"

    async def ask(self, kind, details):
        request_id = str(uuid4())
        item = {"id": request_id, "kind": kind, "turn_id": self.turn_id, **details}
        future = asyncio.get_running_loop().create_future()
        self.emit("input.requested", item)
        self.pending[request_id] = (item, future)
        try:
            return await future
        finally:
            if self.pending.pop(request_id, None) is not None:
                self.emit("input.resolved", {"id": request_id, "turn_id": item["turn_id"], "status": "cancelled"})

    def answer_request(self, item, future, response):
        self.emit("input.resolved", {
            "id": item["id"], "turn_id": item["turn_id"], "status": "answered", "response": response,
        })
        self.pending.pop(item["id"])
        future.set_result(response)

    async def run(self):
        try:
            await self.agent.run()
            raise RuntimeError(f"{self.provider} session ended")
        except Exception:
            logging.exception("Agent session failed")
            self.complete({"status": "failed", "error": "The agent process stopped"})
            self.state = "failed"
            self.emit("agent.error", {"message": "The agent process stopped"})


def create_app(worker, token):
    @web.middleware
    async def authorize(request, handler):
        if token and request.path != "/healthz" and not hmac.compare_digest(
            request.headers.get("Authorization", "").encode(), f"Bearer {token}".encode()
        ):
            raise web.HTTPUnauthorized()
        return await handler(request)

    routes = web.RouteTableDef()

    @routes.get("/healthz")
    async def health(_request):
        status = 200 if worker.state in {"ready", "running"} else 503
        return web.json_response({"state": worker.state}, status=status)

    @routes.get("/session")
    async def session(_request):
        return web.json_response({"provider": worker.provider, "state": worker.state})

    @routes.get("/events")
    async def events(request):
        oldest = worker.events[0][0] if worker.events else worker.history.event_id + 1
        try:
            cursor = int(request.headers.get("Last-Event-ID", request.query.get("after", oldest - 1)))
        except ValueError:
            raise web.HTTPBadRequest(text="Invalid Last-Event-ID")
        if cursor < oldest - 1 or cursor > worker.history.event_id:
            raise web.HTTPConflict(text="Event cursor is no longer available")

        replay = [frame for event_id, frame in worker.events if event_id > cursor]
        queue = asyncio.Queue(maxsize=64)
        worker.subscribers.add(queue)
        response = web.StreamResponse(headers={"Content-Type": "text/event-stream", "Cache-Control": "no-cache"})
        try:
            await response.prepare(request)
            await response.write(b": connected\n\n")
            for frame in replay:
                await response.write(frame)
            while True:
                try:
                    async with asyncio.timeout(15):
                        frame = await queue.get()
                except TimeoutError:
                    frame = b": heartbeat\n\n"
                if frame is None:
                    break
                await response.write(frame)
        except ConnectionResetError:
            pass
        finally:
            worker.subscribers.discard(queue)
        return response

    @routes.get("/requests")
    async def pending_requests(_request):
        return web.json_response([item for item, future in worker.pending.values() if not future.done()])

    @routes.get("/messages")
    async def messages(_request):
        return web.json_response(worker.history.snapshot(), headers={"Cache-Control": "no-store"})

    async def read_object(request):
        try:
            body = await request.json()
        except (ValueError, UnicodeError):
            raise web.HTTPBadRequest(text="Expected a JSON object")
        if not isinstance(body, dict):
            raise web.HTTPBadRequest(text="Expected a JSON object")
        return body

    @routes.post("/messages")
    async def message(request):
        text = (await read_object(request)).get("text")
        if not isinstance(text, str) or not text.strip():
            raise web.HTTPBadRequest(text="Expected nonempty text")
        if worker.state != "ready":
            raise web.HTTPConflict(text=f"Agent state is {worker.state}")
        turn_id = worker.start_turn(text)
        try:
            await worker.agent.send(text)
        except Exception:
            logging.exception("Agent rejected a message")
            worker.complete({"status": "failed", "error": "Agent rejected the message"})
            raise web.HTTPBadGateway(text="Agent rejected the message")
        return web.json_response({"turn_id": turn_id}, status=202)

    @routes.post("/interrupt")
    async def interrupt(_request):
        if worker.state != "running" or not await worker.agent.interrupt():
            raise web.HTTPConflict(text="No interruptible turn")
        return web.Response(status=202)

    @routes.post("/requests/{request_id}")
    async def answer(request):
        body = await read_object(request)
        pending = worker.pending.get(request.match_info["request_id"])
        if not pending or pending[1].done():
            raise web.HTTPNotFound(text="No pending request with that ID")
        item, future = pending
        if item["kind"] == "approval":
            if not isinstance(body.get("allow"), bool):
                raise web.HTTPBadRequest(text="Expected boolean allow")
            worker.answer_request(item, future, {"allow": body["allow"]})
        else:
            answers = body.get("answers")
            if not isinstance(answers, dict):
                raise web.HTTPBadRequest(text="Expected answers by question ID")
            selected = {}
            for question in item["questions"]:
                key = question["id"]
                values = answers.get(key)
                if not isinstance(values, list) or not values or not all(isinstance(value, str) for value in values):
                    raise web.HTTPBadRequest(text="Expected an array of strings for each question ID")
                selected[key] = values
            worker.answer_request(item, future, {"answers": selected})
        return web.Response(status=202)

    async def run_agent(_app):
        task = asyncio.create_task(worker.run())
        try:
            yield
        finally:
            task.cancel()
            try:
                with suppress(asyncio.CancelledError):
                    await task
            finally:
                worker.history.close()

    async def disconnect_clients(_app):
        for queue in tuple(worker.subscribers):
            worker.disconnect(queue)

    app = web.Application(client_max_size=64 * 1024, middlewares=[authorize])
    app.add_routes(routes)
    app.cleanup_ctx.append(run_agent)
    app.on_shutdown.append(disconnect_clients)
    return app


if __name__ == "__main__":
    provider = os.environ.get("AGENT_PROVIDER")
    token = os.environ.pop("WORKER_TOKEN", "")
    if provider not in PROVIDERS:
        raise SystemExit(f"Set AGENT_PROVIDER to one of: {', '.join(PROVIDERS)}")
    if not token and os.environ.get("WORKER_ALLOW_UNAUTHENTICATED") != "true":
        raise SystemExit("Set WORKER_TOKEN to the shared worker API token")
    history_path = os.environ.get("WORKER_HISTORY_PATH", Path.home() / ".local/state/agenty/history.sqlite3")
    worker = Worker(provider, os.environ.get("AGENT_MODEL"), History(history_path))
    web.run_app(create_app(worker, token), host="0.0.0.0", port=int(os.environ.get("WORKER_PORT", "8080")))
