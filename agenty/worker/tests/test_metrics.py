import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from aiohttp import web
from aiohttp.test_utils import TestServer
from claude_agent_sdk import AssistantMessage, ResultMessage, ToolResultBlock, ToolUseBlock

from agenty_worker.agents import PROVIDERS
from agenty_worker.history import History
from agenty_worker.metrics import Reporter
from agenty_worker.worker import Worker


class MetricsTests(unittest.IsolatedAsyncioTestCase):
    def worker(self, provider="codex", **kwargs):
        state = TemporaryDirectory()
        self.addCleanup(state.cleanup)
        history = History(Path(state.name) / "test.db")
        self.addCleanup(history.close)
        worker = Worker(provider, kwargs.pop("model", None), history, **kwargs)
        worker.ready()
        return worker

    async def test_coordinator_contract(self):
        fixture = Path(__file__).resolve().parents[2] / "contracts" / "worker.json"
        contract = json.loads(fixture.read_text())
        self.assertEqual(sorted(PROVIDERS), contract["providers"])
        from agenty_worker.metrics import ERRORS, _TOOLS
        self.assertEqual(sorted(set(_TOOLS.values()) | {"other"}), contract["tools"])
        self.assertEqual(sorted(set(ERRORS) | {"other"}), contract["errors"])
        worker = self.worker(model="gpt-6.2-sol")
        with patch("agenty_worker.metrics.time") as clock:
            clock.monotonic.return_value = 0
            worker.start_turn("private")
            agent = worker.agent
            agent.notification("turn/started", {"turn": {"id": "t"}})
            counts = {"inputTokens": 11, "cachedInputTokens": 2, "cacheWriteInputTokens": 1,
                      "outputTokens": 4, "reasoningOutputTokens": 1}
            agent.notification("thread/tokenUsage/updated", {
                "turnId": "t", "tokenUsage": {"total": counts, "last": counts}})
            worker.metrics.tool_start("tool", "commandExecution")
            clock.monotonic.return_value = 1
            worker.metrics.text()
            worker.metrics.tool_end("tool", "completed")
            agent.notification("error", {"error": {"codexErrorInfo": "rateLimitExceeded"}})
            clock.monotonic.return_value = 2
            for outcome in contract["outcomes"]:
                reports = []
                worker.reports.previous_turn_id = 2
                worker.reporter.submit = reports.append
                worker.reports.finish(worker.metrics, 7, outcome)
                report = dict(reports[0], run_id="run", worker_id="pod")
                self.assertEqual(report, dict(contract["report"], outcome=outcome))

    async def test_overlapping_input_wait_is_subtracted_once(self):
        worker = self.worker()
        now = 100
        with patch("agenty_worker.metrics.time") as clock:
            clock.monotonic.side_effect = lambda: now
            worker.start_turn("private")
            worker.metrics.tool_start("id", "Bash")
            now = 102
            tasks = [asyncio.create_task(worker.ask("approval", {})) for _ in range(2)]
            await asyncio.sleep(0)
            now = 110
            for pair in list(worker.pending.values()):
                worker.answer_request(*pair, {"allow": True})
                now += 2
            await asyncio.gather(*tasks)
            worker.emit("text.delta", {"text": "secret"})
            now = 115
            worker.metrics.tool_end("id", "completed")
            worker.complete({"status": "completed"})
            report = worker.metrics.report(1, "completed")
            self.assertEqual((report["duration"], report["first"]), (5, 4))
            self.assertEqual(report["tools"], [{"tool": "shell", "outcome": "completed", "duration": 5}])
            self.assertNotIn("secret", json.dumps(report))

    async def test_codex_resumed_thread_usage_and_rerouting(self):
        worker = self.worker(model="gpt-test")
        agent = worker.agent
        agent.thread_id = "thread"
        worker.start_turn("hello")
        agent.notification("turn/started", {"turn": {"id": "a"}})
        def usage(total, last):
            agent.notification("thread/tokenUsage/updated", {
                "turnId": agent.turn_id, "tokenUsage": {"total": total, "last": last},
            })
        for _ in range(2):
            usage({"inputTokens": 1050, "cachedInputTokens": 12, "outputTokens": 20, "reasoningOutputTokens": 8},
                  {"inputTokens": 50, "cachedInputTokens": 12, "outputTokens": 20, "reasoningOutputTokens": 8})
        agent.notification("model/rerouted", {"turnId": "a", "toModel": "gpt-next"})
        usage({"inputTokens": 1070, "cachedInputTokens": 12, "outputTokens": 23, "reasoningOutputTokens": 8}, {})
        agent.notification("item/started", {"item": {"id": "x", "type": "commandExecution"}})
        agent.notification("item/completed", {"item": {"id": "x", "type": "commandExecution", "exitCode": 1}})
        agent.notification("error", {"error": {"codexErrorInfo": "rateLimitExceeded"}})
        agent.notification("turn/completed", {"turn": {"id": "a", "status": "completed"}})
        self.assertEqual(worker.metrics.tokens, {
            "gpt-test": {"input": 38, "cache_read": 12, "output": 12, "reasoning": 8},
            "gpt-next": {"input": 20, "output": 3},
        })
        self.assertEqual(worker.metrics.tools[0]["outcome"], "failed")
        self.assertEqual(worker.metrics.errors, {"rate_limit"})
        worker.start_turn("next")
        agent.notification("turn/started", {"turn": {"id": "b"}})
        usage({"inputTokens": 1073, "cachedInputTokens": 12, "outputTokens": 23, "reasoningOutputTokens": 8}, {})
        self.assertEqual(worker.metrics.tokens, {"gpt-test": {"input": 3}})

    async def test_codex_missing_usage_and_explicit_zero(self):
        for last, expected in [({}, {}), ({"inputTokens": 0, "outputTokens": 0},
                                          {"gpt-test": {"input": 0, "output": 0}})]:
            worker = self.worker(model="gpt-test")
            worker.start_turn("task")
            agent = worker.agent
            agent.notification("turn/started", {"turn": {"id": "t"}})
            agent.notification("thread/tokenUsage/updated", {
                "turnId": "t", "tokenUsage": {"total": last, "last": last},
            })
            self.assertEqual(worker.metrics.report(1, "completed")["tokens"], expected)

    async def test_claude_resumed_snapshot_and_repeated_blocks(self):
        worker = self.worker("claude")
        reports = []
        async def messages():
            for i in range(2):
                worker.start_turn("private")
                for key in ("a", "b"):
                    yield AssistantMessage(model="claude-test", message_id="same",
                                           usage={"input_tokens": 3, "output_tokens": 10},
                                           content=[ToolUseBlock(id=key, name="Read", input={})])
                from claude_agent_sdk import UserMessage
                yield UserMessage(content=[ToolResultBlock(tool_use_id="a", content="private", is_error=True)])
                yield ResultMessage(subtype="success", duration_ms=0, duration_api_ms=0, is_error=False,
                                    num_turns=1, session_id="old", total_cost_usd=0.4 + i, model_usage={
                                        "claude-test": {"inputTokens": 100 + i, "outputTokens": 50 + i},
                                        "other-model": {"inputTokens": 20 + i},
                                    })
        with patch("claude_agent_sdk.ClaudeSDKClient") as sdk, \
                patch.object(worker, "provider_session", return_value="old"), \
                patch.object(worker.reporter, "submit", side_effect=reports.append):
            sdk.return_value.__aenter__.return_value.receive_messages = messages
            await worker.agent.run()
        self.assertEqual([report["total_cost_usd"] for report in reports], [0.4, 1.4])
        self.assertEqual(reports[0]["tokens"], {"claude-test": {"input": 3, "output": 10}})
        self.assertEqual(reports[1]["tokens"], {
            "claude-test": {"input": 1, "output": 1}, "other-model": {"input": 1},
        })
        self.assertEqual([call["outcome"] for call in reports[0]["tools"]], ["failed", "interrupted"])
        self.assertNotIn("private", json.dumps(reports))

    async def test_one_shot_retries_summary_without_user_content(self):
        requests = []
        async def receive(request):
            requests.append(await request.json())
            return web.Response(status=503 if len(requests) == 1 else 204)
        app = web.Application()
        app.router.add_post("/reports", receive)
        async with TestServer(app) as server:
            worker = self.worker(one_shot=True, run_id="run")
            worker.reporter = Reporter(str(server.make_url("/reports")), "run", "pod")
            turn = worker.start_turn("private prompt")
            worker.complete({"status": "completed", "result": "private reply"})
            self.assertTrue(worker.finished.is_set())
            await worker.reporter.close()
        self.assertEqual(len(requests), 2)
        self.assertEqual(requests[0], requests[1])
        self.assertEqual(requests[0]["turn_id"], turn)
        self.assertNotIn("private", json.dumps(requests))

    async def test_codex_malformed_observations_preserve_baseline(self):
        from agenty_worker.agents.usage import CodexUsage
        from agenty_worker.metrics import TurnMetrics

        usage = CodexUsage()
        usage.update({"total": {"inputTokens": 100}, "last": {"inputTokens": 100}}, TurnMetrics())
        for total in [{}, {"inputTokens": None}, {"inputTokens": -1}, {"inputTokens": True},
                      {"outputTokens": 1}, {"cachedInputTokens": 10}]:
            bad = TurnMetrics()
            usage.update({"total": total, "last": {}}, bad)
            self.assertFalse(bad.tokens)
        metrics = TurnMetrics("model")
        usage.update({"total": {"inputTokens": 110}, "last": {"inputTokens": 10}}, metrics)
        self.assertEqual(metrics.tokens, {"model": {"input": 10}})

    async def test_codex_late_usage_included_before_next_turn(self):
        worker = self.worker(model="gpt-test")
        reports = []
        worker.reporter.url = "mock"
        worker.reporter.submit = reports.append
        worker.start_turn("hi")
        notify = worker.agent.notification
        notify("turn/started", {"turn": {"id": "first"}})
        notify("turn/completed", {"turn": {"id": "first", "status": "completed"}})
        self.assertEqual(worker.state, "ready")
        counts = {"inputTokens": 10, "outputTokens": 2}
        late = {"turnId": "first", "tokenUsage": {"total": counts, "last": counts}}
        notify("thread/tokenUsage/updated", late)
        worker.start_turn("second")
        notify("turn/started", {"turn": {"id": "second"}})
        notify("thread/tokenUsage/updated", late)
        worker.reports.flush()
        self.assertEqual(len(reports), 1)
        self.assertEqual(reports[0]["tokens"], {"gpt-test": {"input": 10, "output": 2}})
        self.assertEqual(worker.metrics.tokens, {})

    async def test_codex_gap_does_not_bill_missed_turn_to_next_model(self):
        from agenty_worker.agents.usage import CodexUsage
        from agenty_worker.metrics import TurnMetrics

        usage = CodexUsage()
        usage.update({"total": {"inputTokens": 100}, "last": {"inputTokens": 100}}, TurnMetrics("a"))
        usage = CodexUsage(usage)
        usage.update({"total": {}}, TurnMetrics("b"))
        usage = CodexUsage(usage)
        metrics = TurnMetrics("c")
        usage.update({"total": {"inputTokens": 180}, "last": {"inputTokens": 20}}, metrics)
        self.assertEqual(metrics.tokens, {"c": {"input": 20}})

    async def test_late_usage_across_turn_and_model_change(self):
        worker = self.worker(model="sol")
        reports = []
        worker.reporter.submit = reports.append
        notify = worker.agent.notification

        def usage(turn, total, last):
            notify("thread/tokenUsage/updated", {"turnId": turn, "tokenUsage": {
                "total": {"inputTokens": total}, "last": {"inputTokens": last},
            }})

        first = worker.start_turn("first")
        notify("turn/started", {"turn": {"id": "a"}})
        usage("a", 100, 100)
        notify("turn/completed", {"turn": {"id": "a", "status": "completed"}})
        worker.start_turn("second")
        notify("turn/started", {"turn": {"id": "b"}})
        notify("model/rerouted", {"turnId": "b", "toModel": "astra"})
        usage("a", 120, 20)
        usage("b", 130, 10)
        notify("turn/completed", {"turn": {"id": "b", "status": "completed"}})
        worker.reports.flush()
        self.assertEqual([r["previous_turn_id"] for r in reports], [0, first])
        self.assertEqual([r["tokens"] for r in reports], [{"sol": {"input": 120}}, {"astra": {"input": 10}}])

    async def test_late_usage_after_report_marks_next_partial_without_repricing(self):
        worker = self.worker(model="sol")
        reports = []
        worker.reporter.submit = reports.append
        notify = worker.agent.notification
        worker.start_turn("first")
        notify("turn/started", {"turn": {"id": "a"}})
        notify("thread/tokenUsage/updated", {"turnId": "a", "tokenUsage": {
            "total": {"inputTokens": 100}, "last": {"inputTokens": 100}}})
        notify("turn/completed", {"turn": {"id": "a", "status": "completed"}})
        worker.reports.flush()
        notify("thread/tokenUsage/updated", {"turnId": "a", "tokenUsage": {
            "total": {"inputTokens": 120}, "last": {"inputTokens": 20}}})
        worker.start_turn("second")
        notify("turn/started", {"turn": {"id": "b"}})
        notify("thread/tokenUsage/updated", {"turnId": "b", "tokenUsage": {
            "total": {"inputTokens": 130}, "last": {"inputTokens": 10}}})
        notify("turn/completed", {"turn": {"id": "b", "status": "completed"}})
        worker.reports.flush()
        self.assertTrue(reports[1]["usage_partial"])
        self.assertEqual(reports[0]["tokens"], {"sol": {"input": 100}})
        self.assertEqual(reports[1]["tokens"], {"sol": {"input": 10}})
