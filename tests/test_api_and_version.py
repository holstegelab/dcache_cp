from __future__ import annotations

import configparser
import io
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from dcache_cp import cli, version
from dcache_cp.xattrs import NamespaceXattrError

SURF_API = "https://dcacheview.grid.surfsara.nl:22880/api/v1"
# Real answers of SURF's WebDAV door and REST API for a path that does not exist.
WEBDAV_404 = "Path not found: /api/v1/namespace//data/f.part\n"
API_404 = '{"detail":"No such file or directory /data/f.part","title":"Not Found","status":"404"}'


def error(status: int, body: str) -> NamespaceXattrError:
    return NamespaceXattrError("GET", "u", status, body)


class InferApiTests(unittest.TestCase):
    def infer(self, url: str) -> str | None:
        parser = configparser.ConfigParser()
        parser.read_string(f"[r]\ntype = webdav\nurl = {url}\n")
        return cli._infer_api_url_from_remote(parser["r"])

    def test_surf_webdav_hosts_use_the_dcacheview_api(self) -> None:
        for url in ("https://webdav.grid.surfsara.nl/", "https://webdav.grid.surfsara.nl:2880/",
                    "https://webdav.grid.sara.nl:443/", "https://webdav-cert.grid.surfsara.nl/x"):
            with self.subTest(url=url):
                self.assertEqual(self.infer(url), SURF_API)

    def test_other_hosts_keep_the_generic_guess(self) -> None:
        self.assertEqual(self.infer("https://dav.example.org:2880/x"), "https://dav.example.org:2880/api/v1")
        self.assertEqual(self.infer("https://webdav.grid.surfsara.nl.example.org/"),
                         "https://webdav.grid.surfsara.nl.example.org/api/v1")


class WrongApiTests(unittest.TestCase):
    def test_only_a_non_json_404_means_wrong_api(self) -> None:
        self.assertTrue(error(404, WEBDAV_404).is_wrong_api)
        self.assertFalse(error(404, API_404).is_wrong_api)
        self.assertFalse(error(404, "").is_wrong_api)
        self.assertFalse(error(503, "busy").is_wrong_api)

    def test_check_api(self) -> None:
        client = mock.Mock(api="https://wrong/api/v1")
        client.get_user.side_effect = error(404, WEBDAV_404)
        self.assertRegex(cli.check_api(client), "https://wrong/api/v1 is not a dCache REST API.*--api")
        for harmless in (None, error(429, "busy"), error(401, "")):
            client.get_user.side_effect = harmless
            self.assertIsNone(cli.check_api(client))

    def test_unreachable_api_warns_but_continues(self) -> None:
        client = mock.Mock(api=SURF_API)
        client.get_user.side_effect = RuntimeError("timed out")
        with self.assertLogs(cli.LOG, "WARNING") as logs:
            self.assertIsNone(cli.check_api(client))
        self.assertIn("22880", logs.output[0])

    def test_checksum_lookup_names_the_wrong_api(self) -> None:
        client = mock.Mock()
        conf = tempfile.NamedTemporaryFile(suffix=".conf")
        self.addCleanup(conf.close)
        transferer = cli.Transferer(rclone_config=Path(conf.name), remote="r", ada_cmd="unused", api="https://wrong/api/v1",
                                    max_retries=0, retry_wait=0, copy_timeout="1m", checksum_timeout=60,
                                    checksum_client=client)
        client.get_checksums.side_effect = error(404, WEBDAV_404)
        with self.assertRaisesRegex(RuntimeError, "not a dCache REST API"):
            transferer._remote_adler("data/f.part")
        client.get_checksums.side_effect = error(404, API_404)
        with self.assertRaises(FileNotFoundError):
            transferer._remote_adler("data/f.part")

    def test_wrong_api_stops_before_uploading(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "a.md5"
            source.write_text("x")
            conf = Path(tmp) / "r.conf"
            conf.write_text("[r]\ntype = webdav\nurl = https://example.invalid/\nbearer_token = T\n")
            with mock.patch.object(cli, "rclone_bin", return_value="rclone"), \
                 mock.patch.object(cli, "check_macaroon", return_value=None), \
                 mock.patch.object(cli, "plan_upload", return_value=[
                     {"source": source, "resolved_source": source, "rel": "a.md5", "remote_path": "a.md5", "size": 1}]), \
                 mock.patch.object(cli.NamespaceXattrClient, "get_user", side_effect=error(404, WEBDAV_404)), \
                 mock.patch.object(cli.Transferer, "upload") as upload, \
                 mock.patch.dict(cli.os.environ), self.assertLogs(cli.LOG) as logs:
                cli.os.environ.pop("ADA", None)
                cli.os.environ.pop("DCACHE_CP_CHECKSUM", None)
                self.assertEqual(cli.main(["--config", str(conf), "--api", "https://wrong/api/v1", str(source), "r:/"]), 1)
            upload.assert_not_called()
            self.assertIn("not a dCache REST API", "\n".join(logs.output))
            self.assertIn(version.version_string(), logs.output[0])


class VersionTests(unittest.TestCase):
    def test_git_checkout_commit_and_dirty_flag(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self.assertIsNone(version.git_commit(root))

            def git(*args: str) -> str:
                return subprocess.run(["git", "-C", tmp, "-c", "user.name=t", "-c", "user.email=t@example.org", *args],
                                      check=True, capture_output=True, text=True).stdout.strip()
            git("init", "-q")
            (root / "f").write_text("1")
            git("add", "f")
            git("commit", "-qm", "c")
            head = git("log", "-1", "--format=%h")
            self.assertRegex(version.git_commit(root), rf"^{head} \d{{4}}-\d\d-\d\d$")
            (root / "f").write_text("22")
            self.assertTrue(version.git_commit(root).startswith(f"{head}-dirty "))

    def test_unknown_commit_is_stated(self) -> None:
        with mock.patch.object(version, "source_commit", return_value=None):
            self.assertIn("commit unknown", version.version_string())

    def test_summary_shows_version(self) -> None:
        progress = mock.Mock(start_time=0, validated_bytes=0, skipped_bytes=0, validated_files=0, skipped_files=0,
                             total_files=0, total_bytes=0, total_retries=0, failed=[], replaced=[])
        with mock.patch.object(cli.sys, "stderr", io.StringIO()), self.assertLogs(cli.LOG) as logs:
            cli.print_summary(progress, "upload")
        self.assertIn(version.version_string(), "\n".join(logs.output))


if __name__ == "__main__":
    unittest.main()
