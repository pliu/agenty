"""Provider lifetime and admission health, independent of conversation storage."""

import asyncio
import logging


class Supervisor:
    def __init__(self):
        self.finished = asyncio.Event()
        self.outcome = None
        self.online = False
        self.idle_timer = None

    def ready(self, one_shot):
        if not self.finished.is_set():
            self.online = True
            if one_shot:
                self.idle_timer = asyncio.get_running_loop().call_later(90, self.finish, "idle")

    def cancel_idle(self):
        if self.idle_timer is not None:
            self.idle_timer.cancel()
            self.idle_timer = None

    def finish(self, outcome):
        if self.finished.is_set():
            return
        self.cancel_idle()
        self.online = False
        self.outcome = outcome
        self.finished.set()

    def storage_failed(self):
        self.finish("interrupted" if self.online else "startup_failed")

    async def supervise(self, agent, on_failure):
        try:
            await agent.run()
            if not self.finished.is_set():
                raise ConnectionError("Agent session ended")
        except Exception as exc:
            if not self.finished.is_set():
                logging.exception("Agent session failed")
                await on_failure(exc)
        finally:
            # Covers task cancellation and exceptions in failure reporting.
            self.finish("interrupted")
