from __future__ import annotations

import base64
import configparser
import datetime as dt
import sys
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from dcache_cp import cli
from dcache_cp.xattrs import macaroon_expiry


def fake_macaroon(before: str | None) -> str:
    body = b"\x02\x01\x0clocation\x02\x10identifier"
    if before:
        body += b"\x00\x02\x24cid before:" + before.encode() + b".123456789Z"
    body += b"\x00\x02\x24cid activity:UPLOAD,LIST\x00\x00\x06" + bytes(32)
    return base64.urlsafe_b64encode(body).decode().rstrip("=")


def section(token: str):
    cp = configparser.ConfigParser()
    cp.read_string(f"[r]\ntype = webdav\nurl = https://x/\nbearer_token = {token}\n")
    return cp["r"]


def iso(delta: dt.timedelta) -> str:
    return (dt.datetime.now(dt.timezone.utc) + delta).strftime("%Y-%m-%dT%H:%M:%S")


class MacaroonExpiryTests(unittest.TestCase):
    def test_parses_before_caveat(self) -> None:
        self.assertEqual(macaroon_expiry(fake_macaroon("2026-11-18T11:26:28")),
                         dt.datetime(2026, 11, 18, 11, 26, 28, tzinfo=dt.timezone.utc))

    def test_no_expiry_or_not_a_macaroon(self) -> None:
        self.assertIsNone(macaroon_expiry(fake_macaroon(None)))
        self.assertIsNone(macaroon_expiry("not base64 !!"))
        self.assertIsNone(macaroon_expiry(""))


class CheckMacaroonTests(unittest.TestCase):
    def test_expired_is_reported_without_network(self) -> None:
        with mock.patch.object(cli, "run_command", side_effect=AssertionError("network used")):
            msg = cli.check_macaroon(section(fake_macaroon(iso(-dt.timedelta(days=13)))), Path("u.conf"), "r")
        self.assertRegex(msg, r"u\.conf expired on .* \(1[23] days ago\)")

    def test_valid_and_probe_ok(self) -> None:
        ok = mock.Mock(returncode=0, stderr="")
        with mock.patch.object(cli, "run_command", return_value=ok):
            self.assertIsNone(cli.check_macaroon(section(fake_macaroon(iso(dt.timedelta(days=90)))), Path("u.conf"), "r"))

    def test_expiring_soon_warns(self) -> None:
        ok = mock.Mock(returncode=0, stderr="")
        with mock.patch.object(cli, "run_command", return_value=ok), self.assertLogs(cli.LOG, "WARNING"):
            self.assertIsNone(cli.check_macaroon(section(fake_macaroon(iso(dt.timedelta(days=2)))), Path("u.conf"), "r"))

    def test_ip_rejection_is_explained(self) -> None:
        bad = mock.Mock(returncode=1, stderr="NOTICE: Failed to lsjson: couldn't list files: 401 macaroon login "
                        "denied: Invalid macaroon [-:x]: Client fails to match IP caveat ip:194.214.79.0/24\n")
        with mock.patch.object(cli, "run_command", return_value=bad):
            msg = cli.check_macaroon(section(fake_macaroon(None)), Path("u.conf"), "r")
        self.assertIn("IP caveat ip:194.214.79.0/24", msg)
        self.assertIn("IP address is not allowed", msg)

    def test_network_errors_do_not_block(self) -> None:
        bad = mock.Mock(returncode=1, stderr="dial tcp: i/o timeout\n")
        with mock.patch.object(cli, "run_command", return_value=bad):
            self.assertIsNone(cli.check_macaroon(section(fake_macaroon(None)), Path("u.conf"), "r"))

    def test_probe_can_be_disabled(self) -> None:
        with mock.patch.object(cli, "run_command", side_effect=AssertionError("network used")):
            self.assertIsNone(cli.check_macaroon(section(fake_macaroon(None)), Path("u.conf"), "r", probe=False))


if __name__ == "__main__":
    unittest.main()
