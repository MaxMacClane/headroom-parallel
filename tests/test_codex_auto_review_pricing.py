"""Regression checks for unpriced Codex review metrics (stdlib unittest)."""
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from headroom.perf import analyzer
from headroom.pricing import litellm_pricing as pricing
from headroom.proxy import cost
from headroom.proxy import savings_tracker as savings


class CodexAutoReviewPricingTests(unittest.TestCase):
    def setUp(self):
        self.client = SimpleNamespace(model_cost={}, cost_per_token=Mock(return_value=(0.01, 0.02)))
        for target, attribute, value in (
            (savings, "_get_litellm_module", lambda: self.client),
            (cost, "_get_litellm_module", lambda: self.client),
            (analyzer, "_litellm", self.client),
            (analyzer, "_LITELLM_AVAILABLE", True),
            (pricing, "litellm", self.client),
            (pricing, "LITELLM_AVAILABLE", True),
            (pricing, "_resolved_model_cache", {}),
        ):
            patcher = patch.object(target, attribute, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def test_unknown_review_savings_resolver_does_not_probe(self):
        for _ in range(3):
            self.assertEqual(savings._resolve_litellm_model("codex-auto-review"), "codex-auto-review")
        self.client.cost_per_token.assert_not_called()

    def test_unknown_review_shared_resolver_does_not_probe(self):
        for _ in range(3):
            self.assertEqual(pricing.resolve_litellm_model("codex-auto-review"), "codex-auto-review")
        self.client.cost_per_token.assert_not_called()

    def test_unknown_review_keeps_tokens_and_unknown_budget_cost(self):
        self.client.cost_per_token.side_effect = ValueError("unknown review model")
        tracker = cost.CostTracker()
        with self.assertNoLogs(cost.logger, level="WARNING"):
            for _ in range(2):
                self.assertIsNone(tracker.estimate_cost("codex-auto-review", 100, 10))
                tracker.record_tokens("codex-auto-review", tokens_saved=20, tokens_sent=100,
                                      uncached_tokens=100, output_tokens=10)
        self.assertEqual(tracker._requests_by_model["codex-auto-review"], 2)
        self.assertEqual(tracker._tokens_sent_by_model["codex-auto-review"], 200)
        self.assertEqual(tracker._tokens_saved_by_model["codex-auto-review"], 40)
        self.assertFalse(tracker._costs)
        self.client.cost_per_token.assert_not_called()

    def test_existing_unknown_savings_fallback_is_preserved(self):
        self.client.cost_per_token.side_effect = ValueError("unknown review model")
        rate = savings.DEFAULT_FALLBACK_INPUT_COST_PER_TOKEN
        self.assertEqual(savings._estimate_input_cost_usd("codex-auto-review", 100), 100 * rate)
        self.assertEqual(savings._estimate_compression_savings_usd("codex-auto-review", 20), 20 * rate)
        self.assertEqual(savings._estimate_cache_savings_usd("codex-auto-review", 100), 0)
        self.client.cost_per_token.assert_not_called()

    def test_known_prices_still_use_litellm(self):
        for model in ("codex-auto-review", "gpt-6-astra"):
            with self.subTest(model=model):
                self.client.model_cost[model] = {"input_cost_per_token": 0.000002}
                self.client.cost_per_token.reset_mock()
                self.assertEqual(savings._resolve_litellm_model(model), model)
                self.assertEqual(pricing.resolve_litellm_model(model), model)
                self.assertAlmostEqual(cost.CostTracker().estimate_cost(model, 100, 10), 0.03)
                self.client.cost_per_token.assert_called_once()

    def test_free_models_do_not_get_fallback_charges(self):
        self.client.model_cost["free-model"] = {"input_cost_per_token": 0.0}
        self.assertEqual(savings._estimate_input_cost_usd("free-model", 100), 0.0)
        self.assertEqual(savings._estimate_compression_savings_usd("free-model", 100), 0.0)

    def test_unpriced_models_never_probe_and_still_count_tokens(self):
        tracker = cost.CostTracker()
        rate = savings.DEFAULT_FALLBACK_INPUT_COST_PER_TOKEN
        self.client.model_cost["future-v99"] = {"max_tokens": 8000}
        for model in ("gpt-6.3-astra", "gpt-6.2-sol", "future-v99", "other/gpt-4o"):
            with self.subTest(model=model), self.assertNoLogs(cost.logger, level="WARNING"):
                for _ in range(2):
                    self.assertIsNone(tracker.estimate_cost(model, 100, 10))
                    self.assertIsNone(analyzer._litellm_cost(model, 100))
                    tracker.record_tokens(
                        model, tokens_saved=20, tokens_sent=100, uncached_tokens=100, output_tokens=10
                    )
                    self.assertEqual(savings._estimate_input_cost_usd(model, 100), 100 * rate)
                    self.assertEqual(savings._estimate_compression_savings_usd(model, 20), 20 * rate)
                    self.assertEqual(savings._estimate_cache_savings_usd(model, 100), 0)
                self.assertEqual(tracker._requests_by_model[model], 2)
                self.assertEqual(tracker._tokens_sent_by_model[model], 200)
                self.assertEqual(tracker._tokens_saved_by_model[model], 40)
        self.assertFalse(tracker._costs)
        self.client.cost_per_token.assert_not_called()

    def test_new_prefixed_price_after_miss_and_removed_price(self):
        tracker = cost.CostTracker()
        model = "gpt-future"
        self.assertIsNone(tracker.estimate_cost(model, 10, 5))
        self.client.cost_per_token.assert_not_called()
        self.client.model_cost["openai/gpt-future"] = {"input_cost_per_token": 0.001}
        self.assertAlmostEqual(tracker.estimate_cost(model, 10, 5), 0.03)
        self.assertEqual(self.client.cost_per_token.call_args.kwargs["model"], "openai/gpt-future")
        self.assertAlmostEqual(savings._estimate_input_cost_usd(model, 10), 0.01)
        self.assertAlmostEqual(analyzer._litellm_cost(model, 10), 0.01)
        self.client.model_cost.clear()
        self.client.cost_per_token.reset_mock()
        self.assertIsNone(tracker.estimate_cost(model, 10, 5))
        self.client.cost_per_token.assert_not_called()

    def test_provider_qualified_name_and_retired_alias(self):
        self.client.model_cost["gpt-4o"] = {
            "litellm_provider": "openai", "input_cost_per_token": 0.01
        }
        self.client.model_cost["claude-sonnet-4-20250514"] = {"input_cost_per_token": 0.02}
        self.assertEqual(savings._resolve_litellm_model("openai/gpt-4o"), "gpt-4o")
        self.assertIsNone(cost.CostTracker().estimate_cost("other/gpt-4o", 10, 1))
        self.assertEqual(
            pricing.resolve_litellm_model("claude-3-5-sonnet-20241022"), "claude-sonnet-4-20250514"
        )
        self.client.cost_per_token.assert_not_called()

    def test_unrelated_failure_still_reports_warning(self):
        self.client.model_cost["another-model"] = {"input_cost_per_token": 0.001}
        self.client.cost_per_token.side_effect = ValueError("pricing failure")
        with self.assertLogs(cost.logger, level="WARNING") as logs:
            self.assertIsNone(cost.CostTracker().estimate_cost("another-model", 100, 10))
        self.assertIn("pricing failure", " ".join(logs.output))


if __name__ == "__main__":
    unittest.main()
