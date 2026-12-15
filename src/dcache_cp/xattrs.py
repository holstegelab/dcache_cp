from __future__ import annotations

import configparser
import json
import os
import shlex
import subprocess
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any


def urlopen_with_ca_fallback(request, timeout: float = 60):
    """urlopen, retrying with certifi's CA bundle when Python's own CA store is
    missing or incomplete (relocated conda envs, python.org builds on macOS)."""
    import ssl
    try:
        return urllib.request.urlopen(request, timeout=timeout)
    except urllib.error.URLError as exc:
        if isinstance(exc, urllib.error.HTTPError) or not isinstance(exc.reason, ssl.SSLError):
            raise
        try:
            import certifi
        except ImportError:
            raise exc from None
        ctx = ssl.create_default_context(cafile=certifi.where())
        return urllib.request.urlopen(request, timeout=timeout, context=ctx)


def macaroon_expiry(token: str):
    """Return the ``before:`` caveat of a dCache macaroon as an aware UTC datetime,
    or None if the token is not a decodable macaroon or has no expiry.

    Caveats are stored as readable text inside the (base64) macaroon, so no
    signature check or secret is needed to read them."""
    import base64
    import datetime as _dt
    import re
    token = (token or "").strip()
    if not token:
        return None
    try:
        raw = base64.urlsafe_b64decode(token + "=" * (-len(token) % 4))
    except (ValueError, TypeError):
        return None
    times = []
    for m in re.finditer(rb"before:(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)", raw):
        try:
            times.append(_dt.datetime.strptime(m.group(1).decode(), "%Y-%m-%dT%H:%M:%S")
                         .replace(tzinfo=_dt.timezone.utc))
        except ValueError:
            continue
    return min(times) if times else None  # several caveats: the earliest wins


def macaroon_activities(token: str) -> set[str] | None:
    """Return what a dCache macaroon allows (``activity:`` caveats, e.g. {"UPLOAD", "LIST"}),
    or None if the token is not a decodable macaroon or does not limit activities."""
    import base64
    import re
    token = (token or "").strip()
    try:
        raw = base64.urlsafe_b64decode(token + "=" * (-len(token) % 4))
    except (ValueError, TypeError):
        return None
    caveats = [set(m.decode().split(",")) for m in re.findall(rb"activity:([A-Z_,]+)", raw)]
    return set.intersection(*caveats) if caveats else None  # every caveat must hold


class NamespaceXattrError(RuntimeError):
    def __init__(self, method: str, url: str, status: int, body: str):
        detail = body.strip() or "<empty response body>"
        super().__init__(f"{method} {url} failed with HTTP {status}: {detail}")
        self.method = method
        self.url = url
        self.status = status
        self.body = body

    @property
    def is_wrong_api(self) -> bool:
        """404 from something other than a dCache REST API, which reports errors as JSON."""
        return self.status == 404 and bool(self.body.strip()) and not _is_json(self.body)


def _is_json(text: str) -> bool:
    try:
        json.loads(text)
    except ValueError:
        return False
    return True


def normalize_remote_path(remote_path: str) -> str:
    cleaned = str(remote_path).strip("/")
    return f"/{cleaned}" if cleaned else "/"


def encode_namespace_path(remote_path: str) -> str:
    return urllib.parse.quote(normalize_remote_path(remote_path), safe="")


def _extract_bearer_token_from_file(tokenfile: Path) -> str | None:
    try:
        text = tokenfile.read_text(encoding="utf-8")
    except OSError:
        return None

    tokens = [
        line.split("=", 1)[1].strip()
        for line in text.splitlines()
        if line.lstrip().startswith("bearer_token") and "=" in line
    ]
    if len(tokens) > 1:
        raise RuntimeError(f"token file {tokenfile} contains multiple bearer_token entries")
    if tokens:
        value = tokens[0]
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1]
        value = value.strip()
        if value:
            return value

    lines = text.splitlines()
    if not lines:
        return None
    first_line = lines[0].strip()
    return first_line or None


def extract_bearer_token(
    remote_cfg: configparser.SectionProxy | None,
    tokenfile: Path,
) -> str | None:
    if remote_cfg is not None:
        direct = (remote_cfg.get("bearer_token", fallback="") or "").strip()
        if direct:
            return direct

        command_text = (remote_cfg.get("bearer_token_command", fallback="") or "").strip()
        if command_text:
            try:
                result = subprocess.run(
                    shlex.split(command_text),
                    check=True,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )
            except Exception as exc:
                raise RuntimeError(f"could not resolve bearer_token_command: {exc}") from exc
            for line in reversed(result.stdout.splitlines()):
                token = line.strip()
                if token:
                    return token
            raise RuntimeError("bearer_token_command produced no token on stdout")

    env_token = os.environ.get("BEARER_TOKEN", "").strip()
    if env_token:
        return env_token

    return _extract_bearer_token_from_file(tokenfile)


class NamespaceXattrClient:
    def __init__(self, api: str, bearer_token: str):
        self.api = api.rstrip("/")
        self.bearer_token = bearer_token

    def _request(
        self,
        method: str,
        endpoint: str,
        *,
        params: dict[str, str] | None = None,
        payload: dict[str, object] | None = None,
    ) -> Any:
        url = f"{self.api}/{endpoint.lstrip('/')}"
        if params:
            url = f"{url}?{urllib.parse.urlencode(params)}"
        headers = {
            "Accept": "application/json",
            "Authorization": f"Bearer {self.bearer_token}",
        }
        data = None
        if payload is not None:
            headers["Content-Type"] = "application/json"
            data = json.dumps(payload, ensure_ascii=True, separators=(",", ":")).encode("utf-8")

        request = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urlopen_with_ca_fallback(request, timeout=60) as response:
                body = response.read().decode("utf-8", errors="replace")
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")
            raise NamespaceXattrError(method, url, exc.code, body) from None
        except urllib.error.URLError as exc:
            raise RuntimeError(f"{method} {url} failed: {exc.reason}") from exc

        if not body.strip():
            return {}
        try:
            return json.loads(body)
        except json.JSONDecodeError as exc:
            raise RuntimeError(f"{method} {url} returned non-JSON data: {body[:400]}") from exc

    def get_user(self) -> Any:
        """Describe the current login; a cheap request that every dCache REST API answers."""
        return self._request("GET", "user")

    def get_checksums(self, remote_path: str) -> dict[str, str]:
        """Return {TYPE: value} for a file, e.g. {"ADLER32": "9594c65e"}; {} if not yet computed."""
        encoded = encode_namespace_path(remote_path)
        data = self._request("GET", f"namespace/{encoded}", params={"checksum": "true"})
        return {str(c.get("type", "")).upper(): str(c.get("value", ""))
                for c in (data.get("checksums") or []) if c.get("value")}

    def list_xattrs(self, remote_path: str) -> dict[str, str]:
        encoded = encode_namespace_path(remote_path)
        data = self._request("GET", f"namespace/{encoded}", params={"xattr": "true"})
        if not isinstance(data, dict):
            raise RuntimeError(f"unexpected xattr listing response for {remote_path!r}: {data!r}")
        xattrs = data.get("extendedAttributes", {})
        return dict(xattrs) if isinstance(xattrs, dict) else {}

    def set_xattrs(self, remote_path: str, mapping: dict[str, str]) -> None:
        encoded = encode_namespace_path(remote_path)
        self._request(
            "POST",
            f"namespace/{encoded}",
            payload={"action": "set-xattr", "attributes": mapping},
        )

    def remove_xattrs(self, remote_path: str, names: list[str] | tuple[str, ...] | set[str] | str) -> None:
        encoded = encode_namespace_path(remote_path)
        payload_names: object
        if isinstance(names, str):
            payload_names = names
        else:
            payload_names = list(names)
        self._request(
            "POST",
            f"namespace/{encoded}",
            payload={"action": "rm-xattr", "names": payload_names},
        )
