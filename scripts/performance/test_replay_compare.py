import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from replay_compare import workload


class ReplayWorkloadTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name)

    def archive(self, steps):
        raw = json.dumps({"steps": steps}).encode()
        (self.path / "1.json").write_bytes(raw)
        entry = {"file": "1.json", "sha256": hashlib.sha256(raw).hexdigest()}
        manifest = {"format": "tn10-shadow-archive/1", "plans": [entry]}
        self.write_manifest(manifest)
        return manifest

    def write_manifest(self, manifest):
        (self.path / "manifest.json").write_text(json.dumps(manifest))

    def test_empty_workload_cannot_qualify(self):
        self.write_manifest({"format": "tn10-shadow-archive/1", "plans": []})
        with self.assertRaisesRegex(ValueError, "nonempty"):
            workload(self.path)

    def test_anchor_only_workload_cannot_qualify(self):
        self.archive([{"kind": "anchor"}])
        with self.assertRaisesRegex(ValueError, "transactions"):
            workload(self.path)

    def test_counts_new_steps_and_unique_receipts(self):
        self.archive([{"kind": "anchor"}, {"kind": "apply"}])
        receipts, steps = workload(self.path)
        self.assertEqual(len(receipts), 1)
        self.assertEqual(steps, 2)
        self.assertEqual(receipts[0], hashlib.blake2b((self.path / "1.json").read_bytes(), digest_size=32).digest())

    def test_duplicate_plans_rejected(self):
        manifest = self.archive([{"kind": "apply"}])
        manifest["plans"] *= 2
        self.write_manifest(manifest)
        with self.assertRaisesRegex(ValueError, "unique"):
            workload(self.path)

    def test_altered_archive_rejected_before_replay(self):
        self.archive([{"kind": "apply"}])
        (self.path / "1.json").write_text("{}")
        with self.assertRaisesRegex(ValueError, "checksum"):
            workload(self.path)

    def test_path_escape_rejected(self):
        manifest = self.archive([{"kind": "apply"}])
        manifest["plans"][0]["file"] = "../outside.json"
        self.write_manifest(manifest)
        with self.assertRaisesRegex(ValueError, "path"):
            workload(self.path)


if __name__ == "__main__":
    unittest.main()
