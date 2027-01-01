# SPDX-License-Identifier: GPL-3.0-only
"""Build the local_workload example in release mode before running these tests."""
import contextlib
import hashlib
import io
import json
import os
from pathlib import Path
import runpy
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
PROGRAM = Path(os.environ.get("CARGO_TARGET_DIR", ROOT/"target"))/"release/examples/local_workload"


class EvidenceTests(unittest.TestCase):
    def setUp(self):
        self.module = runpy.run_path(str(ROOT/"scripts/notebook_evidence.py"))
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def write(self, name, **options):
        return self.module["write"](self.root/name, program=PROGRAM, **options)

    def test_command_files_and_determinism(self):
        out = self.root/"a"
        with contextlib.redirect_stdout(io.StringIO()) as stdout:
            self.assertEqual(self.module["main"]([str(out), "--program", str(PROGRAM)]), 0)
        evidence = json.loads((out/"evidence.json").read_text())
        self.assertEqual(json.loads(stdout.getvalue()), evidence)
        for name, digest in evidence["files_sha256"].items():
            self.assertEqual(hashlib.sha256((out/name).read_bytes()).hexdigest(), digest)
        self.assertEqual(self.write("b"), evidence)
        other = self.write("c", seed=7)
        self.assertTrue(other["passed"])
        self.assertNotEqual(other["workload_sha256"], evidence["workload_sha256"])
        with self.assertRaises(FileExistsError):
            self.write("a")

    def test_changed_missing_and_misplaced_outputs_are_reported(self):
        self.write("a")

        def failed():
            return {k for k, (value, limit) in self.module["verify"](self.root/"a")[0].items()
                    if value > limit}

        self.assertEqual(failed(), set())
        output = self.root/"a/tasks/0003.json"
        content = json.loads(output.read_text())
        output.unlink()
        self.assertEqual(self.module["verify"](self.root/"a")[0]["output_mismatches"][0], 1)
        output.write_text(json.dumps({**content, "inside": content["inside"]+1}))
        self.assertEqual(failed(), {"output_mismatches"})
        output.write_text(json.dumps(content))
        workload = self.root/"a/workload.json"
        manifest = json.loads(workload.read_text())
        manifest["tasks"][1]["seed"] = manifest["tasks"][0]["seed"]
        manifest["tasks"][2]["start"] += 1
        workload.unlink()
        workload.write_text(json.dumps(manifest))
        self.assertLessEqual({"seed_mismatches", "duplicate_seeds", "partition_errors"}, failed())

    def test_unavailable_adapter_is_an_error(self):
        for adapter in ("slurm", "htcondor"):
            with self.assertRaisesRegex(RuntimeError, "not available"):
                self.write(adapter, adapter=adapter)
            self.assertFalse((self.root/adapter).exists())


if __name__ == "__main__":
    unittest.main()
