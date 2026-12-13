"""Line-delimited JSON-RPC plumbing for a provider subprocess."""

import asyncio
import json


class JsonRPC:
    def init_rpc(self):
        self.next_id = 0
        self.calls = {}
        self.requests = {}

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
                    future.set_exception(RuntimeError("Codex connection closed"))
