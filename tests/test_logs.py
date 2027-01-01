from unittest import TestCase
from unittest.mock import Mock, patch

from saturn_client import SaturnConnection
from saturn_client.core import SaturnHTTPError


@patch("saturn_client.core.SaturnSession")
class PodLogTests(TestCase):
    def test_missing_pod_falls_back_to_history(self, session):
        archive = Mock()
        archive.json.return_value = {"logs": "archived output"}
        for version in ("2026.02.01", "2025.12.01"):
            with self.subTest(version=version):
                status = Mock()
                status.json.return_value = {"version": version}
                get = session.return_value.get
                get.side_effect = [status, SaturnHTTPError("Not found", 404), archive]
                with SaturnConnection("https://example.invalid/", "test", "test") as client:
                    logs = client.get_logs("job", "train", resource_id="job1", pod_name="train-1")
                self.assertIn("archived output", logs)
                get.assert_called_with(
                    "https://example.invalid/api/jobs/job1/logs?pod_name=train-1"
                )

    def test_live_only_does_not_request_history_for_a_missing_pod(self, session):
        get = session.return_value.get
        get.return_value.json.return_value = {"version": "2026.02.01"}
        with SaturnConnection("https://example.invalid/", "test", "test") as client:
            get.reset_mock()
            get.side_effect = SaturnHTTPError("Not found", 404)
            logs = client.get_logs(
                "job",
                "train",
                resource_id="job1",
                pod_name="train-1",
                source="live",
                all_containers=True,
            )
            self.assertEqual(logs, "")
            get.assert_called_once()
