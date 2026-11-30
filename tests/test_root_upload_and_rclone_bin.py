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


class PlanUploadSymlinkTests(unittest.TestCase):
    """Batches assembled via symlinks must be uploaded in full, never silently skipped."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        b = Path(self.tmp.name)
        (b / "store" / "batch1").mkdir(parents=True)
        (b / "store" / "batch2" / "sub").mkdir(parents=True)
        (b / "store" / "batch1" / "f1.cram").write_bytes(b"1")
        (b / "store" / "batch2" / "sub" / "f2.cram").write_bytes(b"2")
        (b / "store" / "f3.cram").write_bytes(b"3")
        self.up = b / "upload"
        self.up.mkdir()
        (self.up / "batch1").symlink_to(b / "store" / "batch1", target_is_directory=True)
        (self.up / "batch2").symlink_to(b / "store" / "batch2", target_is_directory=True)
        (self.up / "f3.cram").symlink_to(b / "store" / "f3.cram")
        (self.up / "own.cram").write_bytes(b"4")
        self.base = b

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_directory_symlinks_are_followed(self) -> None:
        entries = cli.plan_upload(self.up, "/", True)
        self.assertEqual(sorted(e["remote_path"] for e in entries), [
            "upload/batch1/f1.cram", "upload/batch2/sub/f2.cram", "upload/f3.cram", "upload/own.cram"])
        by_rel = {e["rel"]: e for e in entries}
        self.assertEqual(Path(by_rel["f3.cram"]["resolved_source"]).read_bytes(), b"3")
        self.assertEqual(Path(by_rel["batch2/sub/f2.cram"]["resolved_source"]).read_bytes(), b"2")

    def test_broken_symlink_is_an_error(self) -> None:
        (self.up / "missing.cram").symlink_to(self.base / "store" / "nope.cram")
        with self.assertRaisesRegex(FileNotFoundError, "broken symlink"):
            cli.plan_upload(self.up, "/", True)

    def test_symlink_loop_is_rejected(self) -> None:
        (self.base / "store" / "batch1" / "loop").symlink_to(self.base / "store", target_is_directory=True)
        (self.up / "store_link").symlink_to(self.base / "store", target_is_directory=True)
        with self.assertRaisesRegex(ValueError, "symlink loop"):
            cli.plan_upload(self.up, "/", True)

    def test_same_directory_linked_twice_is_not_a_loop(self) -> None:
        (self.up / "batch1_again").symlink_to(self.base / "store" / "batch1", target_is_directory=True)
        entries = cli.plan_upload(self.up, "/", True)
        self.assertIn("upload/batch1_again/f1.cram", [e["remote_path"] for e in entries])

    def test_move_refuses_directory_symlinks_inside_tree(self) -> None:
        with self.assertRaisesRegex(ValueError, "cannot move through a directory symlink"):
            cli.plan_upload(self.up, "/", True, move=True)


class RestChecksumTests(unittest.TestCase):
    """Uploads read checksums from the REST API, so ada (bash + jq) is not needed."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        conf = Path(self.tmp.name) / "r.conf"
        conf.write_text("[r]\ntype = webdav\nurl = https://example.invalid/\nbearer_token = T\n")
        self.client = mock.Mock()
        self.t = cli.Transferer(rclone_config=conf, remote="r", ada_cmd="ada-must-not-run", api="https://x/api/v1",
                                max_retries=0, retry_wait=0, copy_timeout="1m", checksum_timeout=3600,
                                checksum_client=self.client)
        self.t.cancel_event = mock.Mock(wait=mock.Mock(return_value=False),  # no real sleeping
                                        is_set=mock.Mock(return_value=False))
        p = mock.patch.object(cli, "run_ada", side_effect=AssertionError("ada used"))
        p.start()
        self.addCleanup(p.stop)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_returns_lowercase_adler(self) -> None:
        self.client.get_checksums.return_value = {"ADLER32": "9594C65E"}
        self.assertEqual(self.t._remote_adler("a/b.cram"), "9594c65e")
        self.client.get_checksums.assert_called_with("/a/b.cram")

    def test_polls_until_checksum_computed(self) -> None:
        self.client.get_checksums.side_effect = [{}, {}, {"ADLER32": "0000abcd"}]
        self.assertEqual(self.t._remote_adler("f"), "0000abcd")

    def test_missing_path(self) -> None:
        self.client.get_checksums.side_effect = cli.NamespaceXattrError("GET", "u", 404, "")
        with self.assertRaises(FileNotFoundError):
            self.t._remote_adler("f")

    def test_rate_limit_and_transport_errors_are_retried(self) -> None:
        self.client.get_checksums.side_effect = [cli.NamespaceXattrError("GET", "u", 429, ""),
                                                 RuntimeError("GET u failed: timed out"),
                                                 {"ADLER32": "1"}]
        self.assertEqual(self.t._remote_adler("f"), "1")

    def test_forbidden_is_not_retried(self) -> None:
        self.client.get_checksums.side_effect = cli.NamespaceXattrError("GET", "u", 403, "")
        with self.assertRaisesRegex(RuntimeError, "HTTP 403"):
            self.t._remote_adler("f")
        self.assertEqual(self.client.get_checksums.call_count, 1)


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
