"""Offline recovery/status tests; no Kubernetes or storage mutations."""
import importlib.util
import json
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location("topology", Path(__file__).with_name("checkpoint-topology.py"))
topology = importlib.util.module_from_spec(spec)
spec.loader.exec_module(topology)


class RetirementStatusTest(unittest.TestCase):
    def setUp(self):
        name = "streams-m42-pipeline"
        self.record = {
            "version": 1, "purpose": "observation-only", "id": "1" * 32,
            "statefulSetUid": "uid", "generationBefore": 5, "from": 2, "to": 1,
            "replicas": [
                {"ordinal": i, "podName": f"{name}-{i}", "claimName": f"data-{name}-{i}",
                 "podUid": f"pod-{i}", "claimUid": f"claim-{i}", "volumeName": f"pv-{i}"}
                for i in range(2)
            ],
        }
        self.sts = {"metadata": {"name": name, "uid": "uid", "generation": 6, "annotations": {}},
                    "spec": {"replicas": 1}}

    def status(self):
        self.sts["metadata"]["annotations"][topology.RETIREMENT] = json.dumps(self.record)
        return topology.retirement_status(self.sts)

    def test_current_after_restart_never_authorizes_cleanup(self):
        self.assertEqual(self.status()["state"], "observed-topology-only")
        self.assertFalse(self.status()["cleanupAuthorized"])

    def test_recreated_statefulset_is_stale(self):
        self.sts["metadata"]["uid"] = "replacement"
        self.assertEqual(self.status()["state"], "stale")

    def test_scale_up_then_down_is_stale_even_at_same_count(self):
        self.sts["metadata"]["generation"] = 8
        self.assertEqual(self.status()["state"], "stale")

    def test_incomplete_or_duplicate_identity_is_invalid(self):
        self.record["replicas"][1]["claimUid"] = self.record["replicas"][0]["claimUid"]
        self.assertEqual(self.status()["state"], "invalid")

    def test_unrecognized_bytes_are_invalid(self):
        self.sts["metadata"]["annotations"][topology.RETIREMENT] = "malformed"
        self.assertEqual(topology.retirement_status(self.sts)["state"], "invalid")

    def test_no_record_cannot_infer_history_from_ordinal(self):
        self.assertEqual(topology.retirement_status(self.sts)["state"], "none")


if __name__ == "__main__":
    unittest.main()
