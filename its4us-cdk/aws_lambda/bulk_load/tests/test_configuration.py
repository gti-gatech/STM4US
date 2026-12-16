import ast
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", ".."))

from its4us_cdk.configuration.api_routes import API_ROUTES
from its4us_cdk.configuration.lambdas import LAMBDAS


SCHEDULED_JOBS_PATH = os.path.join(
    os.path.dirname(__file__),
    "..",
    "..",
    "..",
    "its4us_cdk",
    "configuration",
    "scheduled_jobs.py",
)


class ImportHistoryConfigurationTests(unittest.TestCase):
    def test_latest_route_is_authenticated_and_uses_latest_lambda(self):
        routes = [
            route for route in API_ROUTES
            if route.path == "/api/bulk-load/latest" and route.method == "GET"
        ]

        self.assertEqual(len(routes), 1)
        self.assertEqual(routes[0].lambda_id, "bulk-load-latest")
        self.assertTrue(routes[0].requires_auth)

    def test_history_lambdas_use_admin_logs_and_shared_prefix(self):
        configs = {
            config.id: config
            for config in LAMBDAS
            if config.id in {"bulk-load", "bulk-load-tracker", "bulk-load-latest"}
        }

        self.assertEqual(set(configs), {"bulk-load", "bulk-load-tracker", "bulk-load-latest"})
        for config_id, config in configs.items():
            if config_id == "bulk-load-latest":
                self.assertFalse(config.needs_admin_export_bucket)
                self.assertTrue(config.needs_admin_export_bucket_read)
            else:
                self.assertTrue(config.needs_admin_export_bucket)
            self.assertEqual(config.history_prefix, "bulk-load-history/")

        self.assertTrue(configs["bulk-load-tracker"].needs_loader_status)
        self.assertEqual(configs["bulk-load-tracker"].reserved_concurrency, 1)

    def test_history_scope_does_not_add_impedance_route(self):
        history_routes = {
            (route.path, route.method, route.lambda_id)
            for route in API_ROUTES
            if "bulk-load" in route.path
        }

        self.assertNotIn(("/api/impedance/import", "POST", "bulk-load"), history_routes)

    def test_tracker_runs_every_five_minutes_in_all_stages(self):
        tree = ast.parse(open(SCHEDULED_JOBS_PATH, encoding="utf-8").read())
        jobs = [
            node for node in ast.walk(tree)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "ScheduledJob"
            and any(
                keyword.arg == "lambda_id"
                and isinstance(keyword.value, ast.Constant)
                and keyword.value.value == "bulk-load-tracker"
                for keyword in node.keywords
            )
        ]

        self.assertEqual(len(jobs), 1)
        job = jobs[0]
        self.assertTrue(
            any(
                keyword.arg == "all_stages"
                and isinstance(keyword.value, ast.Constant)
                and keyword.value.value is True
                for keyword in job.keywords
            )
        )
        self.assertTrue(
            any(
                keyword.arg == "fixed_rate"
                and isinstance(keyword.value, ast.Call)
                and isinstance(keyword.value.func, ast.Attribute)
                and keyword.value.func.attr == "minutes"
                and keyword.value.args[0].value == 5
                for keyword in job.keywords
            )
        )
        self.assertTrue(
            any(
                keyword.arg == "initially_enabled"
                and isinstance(keyword.value, ast.Constant)
                and keyword.value.value is False
                for keyword in job.keywords
            )
        )


if __name__ == "__main__":
    unittest.main()
