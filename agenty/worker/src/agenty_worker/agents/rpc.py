"""Line-delimited JSON-RPC plumbing for a provider subprocess."""

import asyncio
from contextlib import asynccontextmanager
import json
import logging

from .base import ProviderRefused


class JsonRPC:
    def __init__(self, notification, handle_request, *, timeout=30):
        self.timeout = timeout
        self.write_lock = asyncio.Lock()
        self.notification = notification
        self.handle_request = handle_request
        self.process = None
        self.next_id = 0
        self.calls = {}
        self.requests = {}

    @asynccontextmanager
    async def connect(self, *command):
        self.process = await asyncio.create_subprocess_exec(
            *command, stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE, limit=8 * 1024 * 1024,
        )
        reader = asyncio.create_task(self.read_events())
        try:
            yield reader
        finally:
            reader.cancel()
            requests = list(self.requests.values())
            for task in requests:
                task.cancel()
            await asyncio.gather(reader, *requests, return_exceptions=True)
            if self.process.returncode is None:
                self.abort()
                try:
                    await asyncio.wait_for(self.process.wait(), timeout=5)
                except TimeoutError:
                    self.process.kill()
                    await asyncio.wait_for(self.process.wait(), timeout=5)

    def cancel_request(self, request_id):
        task = self.requests.get(request_id)
        if task:
            task.cancel()

    async def write(self, message):
        try:
            async with asyncio.timeout(self.timeout), self.write_lock:
                self.process.stdin.write(json.dumps(message).encode() + b"\n")
                await self.process.stdin.drain()
        except (TimeoutError, OSError):
            self.abort()
            raise

    def abort(self):
        # A stalled subprocess may never consume buffered input.
        if not self.process.stdin.is_closing():
            self.process.stdin.transport.abort()
        if self.process.returncode is None:
            try:
                self.process.terminate()
            except ProcessLookupError:
                pass

    async def respond(self, request_id, method, params):
        try:
            await self.handle_request(request_id, method, params)
        except (TimeoutError, OSError):
            self.abort()
        except Exception:
            logging.exception("Provider request failed")
            try:
                await self.write({"id": request_id, "error": {"code": -32603, "message": "Request failed"}})
            except Exception:
                self.abort()

    def request_done(self, key, task):
        # A task may be cancelled before its coroutine even starts.
        if self.requests.get(key) is task:
            self.requests.pop(key)
        if not task.cancelled() and task.exception() is not None:
            self.abort()

    async def call(self, method, params):
        self.next_id += 1
        request_id = self.next_id
        future = asyncio.get_running_loop().create_future()
        self.calls[request_id] = future
        try:
            async with asyncio.timeout(self.timeout):
                try:
                    await self.write({"id": request_id, "method": method, "params": params})
                except asyncio.CancelledError:
                    self.abort()
                    raise
                return await future
        finally:
            self.calls.pop(request_id, None)
            if future.done() and not future.cancelled():
                future.exception()

    @staticmethod
    def resolve(future, message):
        error = message.get("error")
        if "result" in message and "error" not in message:
            future.set_result(message["result"])
        elif ("result" not in message and isinstance(error, dict)
              and type(error.get("code")) is int and isinstance(error.get("message"), str)):
            future.set_exception(ProviderRefused(error["message"]))
        else:
            future.set_exception(ConnectionError("Invalid provider response"))

    async def read_events(self):
        try:
            async for line in self.process.stdout:
                message = json.loads(line)
                method = message.get("method")
                params = message.get("params") or {}
                request_id = message.get("id")
                if method is not None and request_id is not None:
                    if request_id in self.requests:
                        raise RuntimeError("Duplicate provider request")
                    task = asyncio.create_task(self.respond(request_id, method, params))
                    self.requests[request_id] = task
                    task.add_done_callback(lambda done, key=request_id: self.request_done(key, done))
                elif request_id is not None:
                    future = self.calls.get(request_id)
                    if future and not future.done():
                        self.resolve(future, message)
                else:
                    await self.notification(method, params)
        finally:
            for future in self.calls.values():
                if not future.done():
                    future.set_exception(ConnectionError("Provider connection closed"))
