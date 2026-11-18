import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from dcache_cp import cli


class CurlLargeUploadTests(unittest.TestCase):
    """Large uploads bypass rclone (its TLS client fails single PUTs beyond ~2**37 bytes)."""

    def setUp(self):
        workspace = tempfile.TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        self.root = Path(workspace.name)
        self.config = self.root / "rclone.conf"
        self.config.write_text("[dcache]\ntype = webdav\nurl = https://webdav.example.org/\n"
                               "vendor = other\nbearer_token = SECRET-TOKEN\n"
                               "[local]\ntype = alias\nremote = /nowhere\n")
        self.source = self.root / "big file.bin"
        self.source.write_bytes(b"x" * 10)
        env = patch.dict(os.environ, {"DCACHE_CP_CURL_UPLOAD_BYTES": "8"})
        env.start()
        self.addCleanup(env.stop)

    def transferer(self, remote="dcache"):
        return cli.Transferer(self.config, remote, "unused-ada", None, 0, 0, "300m")

    def fake_run(self, stdout="201 10", seen=None):
        def run(cmd, **kwargs):
            if seen is not None:
                header = next((a[1:] for a in cmd if str(a).startswith("@")), None)
                seen.append((list(cmd), Path(header).read_text() if header else None, kwargs))
            return subprocess.CompletedProcess(cmd, 0, stdout, "")
        return run

    def test_large_upload_uses_curl_with_private_token_header(self):
        seen = []
        with patch.object(cli, "run_command", side_effect=self.fake_run(seen=seen)):
            self.transferer()._rclone_copyto(str(self.source), "dcache:dir/.dcache-cp-1.part")
        cmd, header, kwargs = seen[0]
        self.assertEqual(cmd[0], "curl")
        self.assertIn("--location", cmd)  # dCache redirects the PUT to a pool
        self.assertEqual(cmd[-1], "https://webdav.example.org/dir/.dcache-cp-1.part")
        self.assertEqual(cmd[cmd.index("--speed-time") + 1], "18000")
        self.assertNotIn("SECRET-TOKEN", " ".join(cmd))
        self.assertEqual(header, "Authorization: Bearer SECRET-TOKEN\n")
        self.assertIn("SECRET-TOKEN", kwargs["secrets"])

    def test_incomplete_curl_upload_raises(self):
        for stdout in ("201 9", "307 10", ""):
            with self.subTest(stdout=stdout), patch.object(cli, "run_command", side_effect=self.fake_run(stdout)):
                with self.assertRaisesRegex(RuntimeError, "incomplete"):
                    self.transferer()._rclone_copyto(str(self.source), "dcache:f.part")

    def test_small_upload_and_downloads_keep_using_rclone(self):
        small = self.root / "small"
        small.write_bytes(b"x")
        seen = []
        with patch.object(cli, "run_command", side_effect=self.fake_run(seen=seen)):
            t = self.transferer()
            t._rclone_copyto(str(small), "dcache:f.part")
            t._rclone_copyto("dcache:remote.bin", str(self.root / "local.bin"))
        self.assertEqual([c[0][0] for c in seen], ["rclone", "rclone"])

    def test_threshold_zero_disables_curl(self):
        seen = []
        with patch.dict(os.environ, {"DCACHE_CP_CURL_UPLOAD_BYTES": "0"}), \
                patch.object(cli, "run_command", side_effect=self.fake_run(seen=seen)):
            self.transferer()._rclone_copyto(str(self.source), "dcache:f.part")
        self.assertEqual(seen[0][0][0], "rclone")

    def test_non_webdav_remote_is_refused(self):
        with patch.object(cli, "run_command", side_effect=self.fake_run()):
            with self.assertRaisesRegex(RuntimeError, "not a WebDAV remote"):
                self.transferer("local")._rclone_copyto(str(self.source), "local:f.part")

    def test_rclone_duration_parsing(self):
        self.assertEqual(cli._rclone_duration_seconds("300m"), 18000)
        self.assertEqual(cli._rclone_duration_seconds("1h30m"), 5400)
        self.assertEqual(cli._rclone_duration_seconds("10s"), 10)
        self.assertEqual(cli._rclone_duration_seconds("90"), 90)
        with self.assertRaises(ValueError):
            cli._rclone_duration_seconds("5 minutes")


if __name__ == "__main__":
    unittest.main()
