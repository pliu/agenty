"""Bounded event replay and per-subscriber buffering for a single worker."""

import asyncio
from collections import deque
import json
from uuid import uuid4


class CursorExpired(Exception):
    pass


class EventStream:
    def __init__(self):
        self.epoch = uuid4().hex
        self.sequence = 0
        self.events = deque()
        self.event_bytes = 0
        self.subscribers = set()

    @property
    def cursor(self):
        return f"{self.epoch}:{self.sequence}"

    def publish(self, kind, data):
        event_id = self.sequence + 1

        def encode(event, payload):
            return f"id: {self.epoch}:{event_id}\nevent: {event}\ndata: {json.dumps(payload)}\n\n".encode()

        frame = encode(kind, data)
        if len(frame) > 256 * 1024:
            if kind == "text.delta":
                # Snapshots omit progress. Even a JSON-escaped surrogate pair
                # (12 bytes per character) fits within the frame limit this way.
                text = data["text"]
                size = 16 * 1024
                for start in range(0, len(text), size):
                    self.publish(kind, {**data, "text": text[start:start + size]})
                return
            if kind == "turn.completed":
                status = {key: data[key] for key in ("status", "turn_id", "failure") if key in data}
                frame = encode(kind, status)
            elif kind == "tool":
                frame = encode(kind, {"truncated": True})
            elif kind in {"turn.started", "input.requested"}:
                # The snapshot retains the full prompt or approval details.
                frame = encode("snapshot.required", {})
            else:
                frame = encode("agent.error", {"message": "Agent event exceeded the stream size limit"})
        self.sequence = event_id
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
        oldest = self.events[0][0] if self.events else self.sequence + 1
        cursor = oldest - 1
        if after is not None:
            epoch, _, position = str(after).partition(":")
            if epoch != self.epoch:
                raise CursorExpired
            cursor = int(position)
        if cursor < oldest - 1 or cursor > self.sequence:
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
