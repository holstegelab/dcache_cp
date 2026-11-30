from __future__ import annotations

import hashlib
import io
import os
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest import mock


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from dcache_cp import cli


class PlanUploadRemoteRootTests(unittest.TestCase):
    """Uploading to ``remote:/`` must work: with a chrooted upload macaroon the
    remote root *is* the upload folder."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.base = Path(self.tmp.name)
        (self.base / "data" / "sub").mkdir(parents=True)
        (self.base / "data" / "a.bin").write_bytes(b"a")
        (self.base / "data" / "sub" / "b.bin").write_bytes(b"b")

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_file_to_root(self) -> None:
        for dest in ("/", ""):
            entries = cli.plan_upload(self.base / "data" / "a.bin", dest, False)
            self.assertEqual([e["remote_path"] for e in entries], ["a.bin"])

    def test_directory_to_root_keeps_directory_name(self) -> None:
        for dest in ("/", ""):
            entries = cli.plan_upload(self.base / "data", dest, True)
            self.assertEqual(sorted(e["remote_path"] for e in entries), ["data/a.bin", "data/sub/b.bin"])

    def test_non_root_destination_unchanged(self) -> None:
        entries = cli.plan_upload(self.base / "data" / "a.bin", "/batch1/", False)
        self.assertEqual(entries[0]["remote_path"], "batch1/a.bin")
        entries = cli.plan_upload(self.base / "data" / "a.bin", "/batch1/x.bin", False)
        self.assertEqual(entries[0]["remote_path"], "batch1/x.bin")


class RcloneBinTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.cache = Path(self.tmp.name) / "cache"
        patches = [
            mock.patch.object(cli, "_rclone_resolved", None),
            mock.patch.object(cli, "_rclone_error", None),
            mock.patch.object(cli, "_ADA_CACHE_DIRS", [self.cache]),
            mock.patch.dict(os.environ, {}, clear=False),
        ]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)
        os.environ.pop("DCACHE_CP_RCLONE", None)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_env_override_wins(self) -> None:
        os.environ["DCACHE_CP_RCLONE"] = "/opt/custom/rclone"
        with mock.patch.object(cli.shutil, "which", return_value="/usr/bin/rclone"):
            self.assertEqual(cli.rclone_bin(), "/opt/custom/rclone")

    def test_path_rclone_used_without_download(self) -> None:
        with mock.patch.object(cli.shutil, "which", return_value="/usr/bin/rclone"), \
             mock.patch.object(cli, "_download_rclone") as dl:
            self.assertEqual(cli.rclone_bin(), "/usr/bin/rclone")
            dl.assert_not_called()

    def _fake_release(self, payload: bytes, *, corrupt: bool = False):
        plat = cli._rclone_platform()
        version = "v1.99.0"
        zip_name = f"rclone-{version}-{plat}.zip"
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as zf:
            zf.writestr(f"rclone-{version}-{plat}/rclone", payload)
        data = buf.getvalue()
        digest = hashlib.sha256(b"other" if corrupt else data).hexdigest()
        urls = {
            f"{cli._RCLONE_DOWNLOADS}/version.txt": f"rclone {version}\n".encode(),
            f"{cli._RCLONE_DOWNLOADS}/{version}/SHA256SUMS": f"{digest}  {zip_name}\n".encode(),
            f"{cli._RCLONE_DOWNLOADS}/{version}/{zip_name}": data,
        }
        return lambda url, timeout=60: urls[url]

    def test_downloads_verifies_and_caches_when_missing(self) -> None:
        with mock.patch.object(cli.shutil, "which", return_value=None), \
             mock.patch.object(cli, "_fetch_url", side_effect=self._fake_release(b"#!/bin/sh\n")):
            path = cli.rclone_bin()
        self.assertEqual(path, str(self.cache / "rclone"))
        self.assertTrue(os.access(path, os.X_OK))
        # Second resolution (fresh process) reuses the cache, no network.
        with mock.patch.object(cli, "_rclone_resolved", None), \
             mock.patch.object(cli.shutil, "which", return_value=None), \
             mock.patch.object(cli, "_fetch_url", side_effect=AssertionError("network used")):
            self.assertEqual(cli.rclone_bin(), path)

    def test_checksum_mismatch_is_refused(self) -> None:
        with mock.patch.object(cli.shutil, "which", return_value=None), \
             mock.patch.object(cli, "_fetch_url", side_effect=self._fake_release(b"x", corrupt=True)):
            with self.assertRaisesRegex(RuntimeError, "SHA256 mismatch"):
                cli.rclone_bin()
        self.assertFalse((self.cache / "rclone").exists())

    def test_run_command_substitutes_resolved_rclone(self) -> None:
        os.environ["DCACHE_CP_RCLONE"] = "/bin/echo"
        result = cli.run_command(["rclone", "hello"])
        self.assertEqual(result.stdout.strip(), "hello")


if __name__ == "__main__":
    unittest.main()
