import json
import sys
import tempfile
import unittest
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "automation-scripts"))
from iso27001_check import SAMPLE, check


class EvidenceTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.logs = Path(tmp.name)
        self.data = json.loads(SAMPLE.read_text())
        self.day = date(2026, 2, 19)

    def test_boundary_and_empty_logs(self):
        (self.logs / "empty").touch()
        result = check(self.data, self.day, self.logs)
        self.assertEqual(result["count"], 5)
        self.assertEqual([r["subject"] for r in result["findings"] if r["check"] == "inactive"], ["guest"])
        (self.logs / "sample").write_text("event")
        self.assertEqual(check(self.data, self.day, self.logs)["count"], 4)

    def test_missing_evidence(self):
        for invalid in [{}, {"users": []}, None]:
            with self.assertRaises(ValueError):
                check(invalid, self.day, self.logs)

    def test_invalid_flags_and_future_dates(self):
        for field, value in [("mfa", "false"), ("last_login", "2027-01-01")]:
            data = json.loads(SAMPLE.read_text())
            data["users"][0][field] = value
            with self.assertRaises(ValueError):
                check(data, self.day, self.logs)

    def test_remote_scope_and_failure(self):
        from evidence_source import read_snapshot
        from unittest.mock import patch
        with patch("evidence_source.HTTPSConnection") as connect:
            for origin, index, doc in [("http://example.org", "snap", "1"),
                                       ("https://name@example.org", "snap", "1"),
                                       ("https://example.org", "*", "1"),
                                       ("https://example.org", "snap", "../other")]:
                with self.assertRaises(ValueError):
                    read_snapshot(origin, index, doc, "key")
            connect.assert_not_called()
            response = connect.return_value.getresponse.return_value
            response.status = 302
            with self.assertRaises(ValueError):
                read_snapshot("https://example.org", "snap", "1", "key")
            connect.return_value.request.assert_called_once()
            connect.return_value.close.assert_called_once()
