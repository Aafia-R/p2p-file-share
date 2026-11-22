"""Runs tests/test_start_common.ps1 (Docker start scripts, resume vs -Fresh)
as part of:  python -m unittest tests.test_docker_scripts

Docker itself is not needed: the PowerShell test replaces "docker" with a stub.
Skipped when Windows PowerShell is not available (e.g. on Linux).
"""

import os
import shutil
import subprocess
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCRIPT = os.path.join(ROOT, "tests", "test_start_common.ps1")
POWERSHELL = shutil.which("powershell") or shutil.which("pwsh")


@unittest.skipUnless(os.name == "nt" and POWERSHELL, "needs Windows PowerShell")
class TestDockerStartScripts(unittest.TestCase):
    def test_resume_by_default_fresh_only_when_asked(self):
        result = subprocess.run(
            [POWERSHELL, "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass",
             "-File", SCRIPT],
            cwd=ROOT, capture_output=True, text=True, timeout=120)
        self.assertEqual(result.returncode, 0,
                         f"PowerShell test failed:\n{result.stdout}\n{result.stderr}")
        self.assertIn("ALL START SCRIPT TESTS PASSED", result.stdout)


if __name__ == "__main__":
    unittest.main()
