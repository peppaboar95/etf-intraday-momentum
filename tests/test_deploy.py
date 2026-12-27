"""分享包测试使用临时项目，不触碰实际账户或运行目录。"""
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4
from zipfile import ZipFile

from etf_mom import deploy


class DeploymentTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="ETF 部署 ")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        for name in deploy.FILES:
            target = self.root / name
            target.parent.mkdir(exist_ok=True)
            shutil.copyfile(deploy.ROOT / name, target)

    def test_share_only_includes_public_files_and_rebuilds_adapters(self):
        marker = uuid4().hex.encode()
        for name in ("config_local.py", "config_example.py", "config.local.json", "tqsdk.local.json",
                     "qmt_adapter_stk.py", "qmt_adapter_opt.py", "state/engine_state.json",
                     "dist/old.zip", "etf_mom/debug.py", "tests/test_private.py", ".venv/local"):
            path = self.root / name
            path.parent.mkdir(exist_ok=True)
            path.write_bytes(marker)
        with ZipFile(deploy.pack(self.root)) as package:
            self.assertCountEqual(package.namelist(), [
                f"{deploy.PROJECT}/{name}" for name in (*deploy.FILES, "config_example.py")
            ])
            self.assertIsNone(package.testzip())
            for name in package.namelist():
                self.assertNotIn(marker, package.read(name))
            package.extractall(self.root / "解压 目录")
        target = self.root / "解压 目录" / deploy.PROJECT
        shutil.copyfile(target / "config_example.py", target / "config_local.py")
        env = {k: v for k, v in os.environ.items() if not k.upper().startswith(("IM_", "PYTHONPATH"))}
        for args in (["generate_adapters.py"], ["-c", (
            "import engine, qmt_adapter_stk, qmt_adapter_opt; engine._apply_local_config(); "
            "assert len(engine.portfolio.enabled(engine.CFG)) == 2; "
            "assert not qmt_adapter_stk.CFG['account'] and not qmt_adapter_opt.CFG['account']"
        )]):
            subprocess.run([sys.executable, "-B", *args], cwd=target, env=env,
                           check=True, capture_output=True, timeout=30)

    def test_missing_template_does_not_publish_or_overwrite(self):
        with patch.object(deploy, "datetime") as clock:
            clock.now.return_value = datetime(2026, 12, 22)
            first = deploy.pack(self.root)
            second = deploy.pack(self.root)
        self.assertNotEqual(first, second)
        (self.root / "etf_mom/qmt_adapter.py.tmpl").unlink()
        with self.assertRaisesRegex(ValueError, "qmt_adapter.py.tmpl"):
            deploy.pack(self.root)
        self.assertCountEqual(first.parent.iterdir(), [first, second])

    def test_install_does_not_continue_after_download_failure(self):
        env = self.root / ".venv"
        (env / "Scripts").mkdir(parents=True)
        (env / "pyvenv.cfg").touch()
        python = env / "Scripts/python.exe"
        python.touch()
        config = self.root / "config_local.py"
        config.write_bytes(b"unchanged")
        failed = subprocess.CalledProcessError(1, "pip")
        with patch.object(subprocess, "run", side_effect=[
                subprocess.CompletedProcess([], 0), failed]) as run:
            with self.assertRaises(subprocess.CalledProcessError):
                deploy.install(self.root)
        self.assertEqual(run.call_count, 2)
        cmd = run.call_args.args[0]
        self.assertEqual(cmd[0], python)
        self.assertIn("--require-hashes", cmd)
        self.assertEqual(config.read_bytes(), b"unchanged")

    def test_incompatible_interpreter_stops_before_install(self):
        with patch.object(sys, "version_info", (3, 12)), patch.object(subprocess, "run") as run:
            with self.assertRaisesRegex(ValueError, "3.13"):
                deploy.install(self.root)
            run.assert_not_called()
