import time
import unittest
from datetime import UTC, datetime
from unittest import mock

from bridge.diagnostic_executor import DiagnosticDenied, DiagnosticExecutor
from bridge.routing_usage import bounds, query_range, summarize

NOW = time.time() + 60


def row(ident, start, model, source, threshold=None, config="c8c93278", ms=1000, tokens=100):
    evidence = {"source": source}
    if threshold is not None:
        evidence["threshold"] = threshold
    return {
        "request_id": ident,
        "model_group": "coding-router",
        "model": model,
        "startTime": start,
        "request_duration_ms": ms,
        "prompt_tokens": tokens,
        "completion_tokens": 10,
        "spend": 0.001,
        "metadata": {
            "routing_decision": {
                "router_config_fingerprint": config,
                "switchyard_evidence": evidence,
            }
        },
    }


SOL = "chatgpt/gpt-6.2-sol"
DS = "deepinfra/deepseek-ai/DeepSeek-V4.1-Flash-1017"


class SummarizeTests(unittest.TestCase):
    def test_splits_on_cutover_and_ignores_other_groups_and_bad_rows(self):
        rows = [
            row("a", "2026-12-09T16:30:00+00:00", DS, "dimensions", 0.42),
            row("a", "2026-12-09T16:30:00+00:00", DS, "dimensions", 0.42),
            row("b", "2026-12-09T17:30:00+00:00", SOL, "llm-classifier", 0.45, config="088ad1e6"),
            row("c", "2026-12-09T17:30:00+00:00", SOL, "capable_hold", config="088ad1e6"),
            {**row("d", "2026-12-09T17:30:00+00:00", SOL, "capable_hold"), "model_group": "judge-gemma"},
            row("e", "2026-12-09T18:30:00+00:00", SOL, "capable_hold"),
            {**row("f", "2026-12-09T17:30:00+00:00", SOL, "capable_hold"), "startTime": "not-a-time"},
        ]
        report = summarize(rows, bounds("2026-12-09T17:00Z", 60))
        self.assertIn("Before: n=1, Sol 0 (0.0%)", report)
        self.assertIn("dimensions 0/1", report)
        self.assertIn("Thresholds dimensions:0.42", report)
        self.assertIn("After: n=2, Sol 2 (100.0%)", report)
        self.assertIn("judge 1/1", report)
        self.assertIn("hold 1/1", report)
        self.assertIn("cfg 088ad1e6", report)
        self.assertNotIn("judge-gemma", report)

    def test_empty_window_reports_zero(self):
        self.assertIn("After: n=0, Sol 0 (0.0%)", summarize([], bounds("2026-12-09T17:00Z", 5)))


class BoundsTests(unittest.TestCase):
    def test_bounds(self):
        start, split, end = bounds("2026-12-09T17:00Z", 30)
        self.assertEqual(split, datetime(2026, 12, 9, 17, tzinfo=UTC))
        self.assertEqual((end - split).seconds, 1800)
        self.assertEqual(split - start, end - split)
        self.assertEqual(query_range((start, split, end)), ("2026-12-09", "2026-12-10"))

    def test_rejects_out_of_range_minutes(self):
        for minutes in (0, 121):
            with self.assertRaises(ValueError):
                bounds("2026-12-09T17:00Z", minutes)


class UsageExecutorTests(unittest.TestCase):
    def setUp(self):
        self.reads = mock.Mock()
        self.reads.coding_router_usage.return_value = "LiteLLM coding-router, 2026-12-09 17:00 UTC +/-30 min."
        self.executor = DiagnosticExecutor(lambda _: "ses_test", self.reads)

    def test_runs_command_inside_scope(self):
        report = self.executor.run(
            "ses_test",
            "collab start LiteLLM coding-router 2026-12-09T17:00Z 30m",
            "op",
            scope=("litellm",),
            deadline=NOW,
        )
        self.assertTrue(report.startswith("LiteLLM coding-router"))
        self.reads.coding_router_usage.assert_called_once()
        self.assertEqual(self.reads.coding_router_usage.call_args.args[0], bounds("2026-12-09T17:00Z", 30))

    def test_denies_outside_scope(self):
        with self.assertRaises(DiagnosticDenied):
            self.executor.run(
                "ses_test", "collab start LiteLLM coding-router 2026-12-09T17:00Z 30m", "op", scope=("lens",), deadline=NOW
            )
        self.reads.coding_router_usage.assert_not_called()

    def test_denies_bad_window(self):
        with self.assertRaises(DiagnosticDenied):
            self.executor.run(
                "ses_test",
                "collab start LiteLLM coding-router 2026-12-09T17:00Z 999m",
                "op",
                scope=("litellm",),
                deadline=NOW,
            )


if __name__ == "__main__":
    unittest.main()
