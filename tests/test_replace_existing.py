from __future__ import annotations

import base64
import configparser
import sys
import tempfile
import unittest
import zlib
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from dcache_cp import cli
from dcache_cp.xattrs import macaroon_activities


def adler(data: bytes) -> str:
    return format(zlib.adler32(data) & 0xFFFFFFFF, "08x")


def fake_macaroon(*activities: str) -> str:
    body = b"0018location x\n" + b"".join(b"0020cid activity:" + a.encode() + b"\n" for a in activities)
    return base64.urlsafe_b64encode(body + b"002fsignature " + bytes(32) + b"\n").decode().rstrip("=")


class FakeDcache:
    """In-memory dCache: without DELETE, files cannot be removed or renamed over."""

    def __init__(self, can_delete: bool):
        self.can_delete = can_delete
        self.files: dict[str, bytes] = {}
        self.uploads = 0
        self.fail_move_to: str | None = None

    def attach(self, transferer: cli.Transferer) -> None:
        transferer._rclone_mkdir = lambda path: None
        transferer._rclone_copyto = self.copyto
        transferer._rclone_moveto = self.moveto
        transferer._rclone_deletefile = self.delete
        transferer._remote_adler = self.adler
        transferer._remote_exists = lambda path: path in self.files

    def copyto(self, src: str, dst: str) -> None:
        self.uploads += 1
        self.files[dst.partition(":")[2]] = Path(src).read_bytes()

    def moveto(self, src: str, dst: str, *, cancellable: bool = True) -> None:
        src, dst = src.partition(":")[2], dst.partition(":")[2]
        if dst == self.fail_move_to:
            self.fail_move_to = None  # only once, so putting the old file back can succeed
            raise RuntimeError("move failed")
        if dst in self.files and not self.can_delete:
            raise RuntimeError("403 Forbidden")
        self.files[dst] = self.files.pop(src)

    def delete(self, target: str) -> None:
        if not self.can_delete:
            raise RuntimeError("403 Forbidden")
        self.files.pop(target.partition(":")[2], None)

    def adler(self, path: str) -> str:
        if path not in self.files:
            raise FileNotFoundError(path)
        return adler(self.files[path])


class ReplaceExistingTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        (self.root / "r.conf").write_text("[r]\ntype = webdav\n")
        self.source = self.root / "a.txt"
        self.source.write_bytes(b"new")

    def upload(self, existing: bytes | None, *, can_delete: bool, replace: bool, fail_move_to: str | None = None, **kwargs):
        self.remote = FakeDcache(can_delete)
        self.remote.fail_move_to = fail_move_to
        if existing is not None:
            self.remote.files["d/a.txt"] = existing
        transferer = cli.Transferer(rclone_config=self.root / "r.conf", remote="r", ada_cmd="unused", api=None,
                                    max_retries=2, retry_wait=0, copy_timeout="1m",
                                    can_delete=can_delete, replace_existing=replace, **kwargs)
        self.remote.attach(transferer)
        return transferer.upload({"resolved_source": self.source, "source": self.source, "rel": "a.txt",
                                  "remote_path": "d/a.txt", "size": 3})

    def test_same_checksum_is_skipped(self) -> None:
        for can_delete in (True, False):
            for replace in (True, False):
                with self.subTest(can_delete=can_delete, replace=replace):
                    self.assertTrue(self.upload(b"new", can_delete=can_delete, replace=replace)["skipped"])
                    self.assertEqual(self.remote.files, {"d/a.txt": b"new"})
                    self.assertEqual(self.remote.uploads, 0)

    def test_new_file_is_uploaded(self) -> None:
        for replace in (True, False):
            self.assertIsNone(self.upload(None, can_delete=False, replace=replace)["replaced"])
            self.assertEqual(self.remote.files, {"d/a.txt": b"new"})

    def test_different_file_without_delete_is_refused_before_uploading(self) -> None:
        with self.assertRaisesRegex(RuntimeError, "already exists.*--replace-existing"):
            self.upload(b"old", can_delete=False, replace=False)
        self.assertEqual(self.remote.files, {"d/a.txt": b"old"})
        self.assertEqual(self.remote.uploads, 0)

    def test_different_file_with_delete_is_overwritten_with_a_warning(self) -> None:
        with self.assertLogs(cli.LOG, "WARNING") as logs:
            self.upload(b"old", can_delete=True, replace=False)
        self.assertIn("overwriting d/a.txt", logs.output[0])
        self.assertEqual(self.remote.files, {"d/a.txt": b"new"})

    def test_replace_keeps_the_old_file_with_or_without_delete(self) -> None:
        for can_delete in (True, False):
            with self.subTest(can_delete=can_delete):
                replaced = self.upload(b"old", can_delete=can_delete, replace=True)["replaced"]
                self.assertRegex(replaced, rf"^d/a\.txt\.replaced-\d{{8}}-\d{{6}}-{adler(b'old')}$")
                self.assertEqual(self.remote.files, {"d/a.txt": b"new", replaced: b"old"})

    def test_old_file_is_put_back_if_the_second_rename_fails(self) -> None:
        with self.assertLogs(cli.LOG, "WARNING"), self.assertRaisesRegex(RuntimeError, "source retained"):
            self.upload(b"old", can_delete=False, replace=True, fail_move_to="d/a.txt")
        self.assertEqual(self.remote.files.pop("d/a.txt"), b"old")
        self.assertEqual(list(self.remote.files.values()), [b"new"])  # the verified .part
        self.assertTrue(self.source.exists())

    def test_replace_stops_if_the_existing_file_cannot_be_checked(self) -> None:
        with mock.patch.object(FakeDcache, "adler", side_effect=RuntimeError("HTTP 503")), \
                self.assertRaisesRegex(RuntimeError, "cannot check for an existing"):
            self.upload(b"old", can_delete=True, replace=True)
        self.assertEqual(self.remote.files, {"d/a.txt": b"old"})

    def test_no_skip_verified_without_delete_is_refused(self) -> None:
        with self.assertRaisesRegex(RuntimeError, "already exists"):
            self.upload(b"new", can_delete=False, replace=False, skip_verified=False)
        self.assertEqual(self.remote.uploads, 0)

    def test_invalid_option_combinations(self) -> None:
        conf = ["--config", str(self.root / "r.conf"), "--replace-existing"]
        for args in ([str(self.source), "r:/", "--no-skip-verified"], ["r:/a", str(self.root)]):
            with self.assertLogs(cli.LOG, "ERROR") as logs:
                self.assertEqual(cli.main(conf + args), 1)
            self.assertIn("--replace-existing", logs.output[0])


class MacaroonActivityTests(unittest.TestCase):
    def test_activities(self) -> None:
        self.assertEqual(macaroon_activities(fake_macaroon("UPLOAD,DELETE,LIST")), {"UPLOAD", "DELETE", "LIST"})
        self.assertEqual(macaroon_activities(fake_macaroon("UPLOAD,DELETE", "UPLOAD,LIST")), {"UPLOAD"})
        for token in (fake_macaroon(), "", "not a macaroon !!"):
            self.assertIsNone(macaroon_activities(token))

    def test_can_delete_unless_the_macaroon_leaves_it_out(self) -> None:
        parser = configparser.ConfigParser()
        parser["r"] = {}
        self.assertTrue(cli._macaroon_can_delete(parser["r"]))
        parser["r"]["bearer_token"] = fake_macaroon("UPLOAD,MANAGE")
        self.assertFalse(cli._macaroon_can_delete(parser["r"]))
        parser["r"]["bearer_token"] = fake_macaroon("UPLOAD,MANAGE,DELETE")
        self.assertTrue(cli._macaroon_can_delete(parser["r"]))


if __name__ == "__main__":
    unittest.main()
