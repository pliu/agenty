"""Line-delimited JSON-RPC plumbing for a provider subprocess."""

import asyncio
from contextlib import asynccontextmanager
import json


class JsonRPC:
    def __init__(self, notification, handle_request):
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
                self.process.terminate()
                try:
                    await asyncio.wait_for(self.process.wait(), timeout=5)
                except TimeoutError:
                    self.process.kill()
                    await self.process.wait()

    def cancel_request(self, request_id):
        task = self.requests.get(request_id)
        if task:
            task.cancel()

    async def write(self, message):
        self.process.stdin.write(json.dumps(message).encode() + b"\n")
        await self.process.stdin.drain()

    async def call(self, method, params):
        self.next_id += 1
        request_id = self.next_id
        future = asyncio.get_running_loop().create_future()
        self.calls[request_id] = future
        try:
            await self.write({"id": request_id, "method": method, "params": params})
            return await asyncio.wait_for(future, timeout=30)
        finally:
            self.calls.pop(request_id, None)

    async def read_events(self):
        try:
            async for line in self.process.stdout:
                message = json.loads(line)
                method = message.get("method")
                params = message.get("params", {})
                request_id = message.get("id")
                if method is not None and request_id is not None:
                    task = asyncio.create_task(self.handle_request(request_id, method, params))
                    self.requests[request_id] = task
                    task.add_done_callback(lambda _, key=request_id: self.requests.pop(key, None))
                elif request_id is not None:
                    future = self.calls.get(request_id)
                    if future and not future.done():
                        if "error" in message:
                            future.set_exception(RuntimeError(message["error"]["message"]))
                        else:
                            future.set_result(message.get("result"))
                else:
                    self.notification(method, params)
        finally:
            for future in self.calls.values():
                if not future.done():
                    future.set_exception(RuntimeError("Provider connection closed"))
