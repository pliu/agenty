"""Bounded event replay and per-subscriber buffering for a single worker."""

import asyncio
from collections import deque
import json


class CursorExpired(Exception):
    pass


class EventStream:
    def __init__(self, history):
        self.history = history
        self.events = deque()
        self.event_bytes = 0
        self.subscribers = set()

    def publish(self, kind, data, *, request_key=None):
        event_id = self.history.event_id + 1
        frame = f"id: {event_id}\nevent: {kind}\ndata: {json.dumps(data)}\n\n".encode()
        if len(frame) > 256 * 1024:
            if kind == "turn.completed":
                status = {key: data[key] for key in ("status", "turn_id", "failure") if key in data}
                frame = f"id: {event_id}\nevent: {kind}\ndata: {json.dumps(status)}\n\n".encode()
            elif kind == "tool":
                frame = f"id: {event_id}\nevent: tool\ndata: {{\"truncated\":true}}\n\n".encode()
            elif kind in {"turn.started", "input.requested", "text.delta"}:
                # The snapshot retains the full prompt or approval details.
                frame = f"id: {event_id}\nevent: snapshot.required\ndata: {{}}\n\n".encode()
            else:
                frame = (f"id: {event_id}\nevent: agent.error\n"
                         'data: {"message":"Agent event exceeded the stream size limit"}\n\n').encode()
        self.history.record(event_id, kind, data, request_key=request_key)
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

    def subscribe(self, after=None):
        oldest = self.events[0][0] if self.events else self.history.event_id + 1
        cursor = oldest - 1 if after is None else int(after)
        if cursor < oldest - 1 or cursor > self.history.event_id:
            raise CursorExpired
        # Capture replay and register the subscriber without yielding.
        replay = [frame for event_id, frame in self.events if event_id > cursor]
        queue = asyncio.Queue(maxsize=64)
        self.subscribers.add(queue)
        return replay, queue

    def close(self):
        for queue in tuple(self.subscribers):
            self.disconnect(queue)

    def disconnect(self, queue):
        self.subscribers.discard(queue)
        while not queue.empty():
            queue.get_nowait()
        queue.put_nowait(None)
