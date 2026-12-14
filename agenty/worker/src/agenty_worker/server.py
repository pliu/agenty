"""HTTP routes and SSE delivery for the worker."""

import asyncio
import hmac
import os
import signal

from aiohttp import web

from .events import CursorExpired
from .worker import AgentRejected, TurnConflict, WorkerUnavailable


MAX_KEY_BYTES = 128
MAX_PROMPT_BYTES = 1 << 20


def create_app(worker, token, *, pod_uid=None):

    @web.middleware
    async def authorize(request, handler):
        if token and request.path != "/healthz" and not hmac.compare_digest(
            request.headers.get("Authorization", "").encode(), f"Bearer {token}".encode()
        ):
            raise web.HTTPUnauthorized()
        target_uid = request.headers.get("Agenty-Worker-UID")
        if pod_uid and target_uid is not None and target_uid != pod_uid:
            raise web.HTTPConflict(text="Worker pod has changed", headers={"Agenty-Identity-Mismatch": "true"})
        return await handler(request)

    routes = web.RouteTableDef()

    @routes.get("/healthz")
    async def health(_request):
        available = worker.supervisor.online or worker.outcome in {"completed", "failed", "idle"}
        return web.json_response({"state": worker.state}, status=200 if available else 503)

    @routes.get("/session")
    async def session(_request):
        return web.json_response({"provider": worker.provider, "state": worker.state})

    @routes.get("/events")
    async def events(request):
        try:
            replay, queue = worker.stream.subscribe(request.headers.get("Last-Event-ID", request.query.get("after")))
        except ValueError:
            raise web.HTTPBadRequest(text="Invalid Last-Event-ID")
        except CursorExpired:
            raise web.HTTPConflict(text="Event cursor is no longer available")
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
            worker.stream.disconnect(queue)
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
        key = request.headers.get("Idempotency-Key")
        if key is not None and (not key.strip() or len(key.encode()) > MAX_KEY_BYTES):
            raise web.HTTPBadRequest(text="Invalid idempotency key")
        if not isinstance(text, str) or not text.strip():
            raise web.HTTPBadRequest(text="Expected nonempty text")
        try:
            turn_id = await worker.submit(text, key, expected_run=request.headers.get("Agenty-Run-ID"))
        except WorkerUnavailable as error:
            raise web.HTTPConflict(text=str(error), headers={"Retry-After": "1"})
        except TurnConflict as error:
            raise web.HTTPConflict(text=str(error))
        except AgentRejected as error:
            return web.json_response({
                "code": "turn_ended", "turn_id": error.turn_id, "status": error.status,
                "message": f"{error}. Check the history before sending again to start a new turn.",
            }, status=409)
        return web.json_response({"turn_id": turn_id}, status=202)

    @routes.post("/interrupt")
    async def interrupt(request):
        target = await read_object(request)
        try:
            interrupted = await worker.interrupt(target.get("run_id", ""), target.get("turn_id"))
        except WorkerUnavailable as error:
            raise web.HTTPServiceUnavailable(text=str(error)) from error
        if not interrupted:
            raise web.HTTPConflict(text="The active turn has changed")
        return web.Response(status=202)

    @routes.post("/requests/{request_id}")
    async def answer(request):
        body = await read_object(request.clone(client_max_size=64 * 1024))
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
            await worker.shutdown(task)

    async def disconnect_clients(_app):
        worker.stream.close()

    async def stop_on_finish(_app):
        async def shutdown():
            await worker.finished.wait()
            # Give the stream time to deliver the saved terminal event and any snapshot fetch.
            await asyncio.sleep(2)
            os.kill(os.getpid(), signal.SIGTERM)

        task = asyncio.create_task(shutdown())
        try:
            yield
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    app = web.Application(client_max_size=MAX_PROMPT_BYTES, middlewares=[authorize])
    app.add_routes(routes)
    app.cleanup_ctx.append(run_agent)
    app.cleanup_ctx.append(stop_on_finish)
    app.on_shutdown.append(disconnect_clients)
    return app
