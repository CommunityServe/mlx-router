"""HTTP frame sink posting changed RGB888 frames to a pixoticker relay / ESP32 driver."""
from __future__ import annotations

import http.client
import os
import threading
import time
import urllib.error
import urllib.request
from typing import Optional
from urllib.parse import urlparse


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Refuse every HTTP redirect rather than following it."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise urllib.error.HTTPError(req.full_url, code, f"redirect blocked ({code})", headers, fp)


class FrameSink:
    """Posts raw 24,576-byte RGB888 frames to url.rstrip('/') + '/frame?fmt=888' on change."""

    def __init__(
        self,
        url: str,
        key_file: Optional[str] = None,
        timeout: float = 5.0,
        clock=time.time,
    ):
        parsed = urlparse(url or "")
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            raise ValueError(f"invalid mirror url: {url!r}")
        self.url = url.rstrip("/")
        self.key_file = key_file
        self.timeout = timeout
        self.clock = clock
        self._opener = urllib.request.build_opener(_NoRedirectHandler())
        self._lock = threading.Lock()
        self._last_frame: Optional[bytes] = None
        self.sent: int = 0
        self.last_sent_at: Optional[float] = None
        self.last_ok: Optional[bool] = None
        self.last_error: Optional[str] = None

    def _read_key(self) -> Optional[str]:
        if not self.key_file:
            return None
        path = os.path.expanduser(self.key_file)
        with open(path, "r", encoding="utf-8") as f:
            key = f.read().strip()
        return key or None

    def reset(self) -> None:
        """Clear last sent frame cache so the next push sends unconditionally."""
        with self._lock:
            self._last_frame = None

    def status(self, private: bool, enabled: bool) -> dict:
        with self._lock:
            info = {
                "enabled": enabled,
                "sent": self.sent,
                "last_sent_at": self.last_sent_at,
                "last_ok": self.last_ok,
            }
            if private:
                info["url"] = self.url
                info["last_error"] = self.last_error
            return info

    def push(self, frame_rgb: bytes) -> bool:
        """POST frame_rgb only if it differs from the last successfully sent frame."""
        with self._lock:
            if frame_rgb == self._last_frame:
                return False

        headers = {"Content-Type": "application/octet-stream"}
        try:
            key = self._read_key()
        except OSError as err:
            with self._lock:
                self.last_ok = False
                self.last_error = f"key file unreadable: {err.__class__.__name__}"
            return False
        if key:
            headers["X-Api-Key"] = key

        req = urllib.request.Request(
            self.url + "/frame?fmt=888",
            data=frame_rgb,
            method="POST",
            headers=headers,
        )
        try:
            with self._opener.open(req, timeout=self.timeout) as resp:
                resp.read()
        except urllib.error.HTTPError as err:
            with self._lock:
                self.last_ok = False
                self.last_error = f"HTTP {err.code}"
            return False
        except (OSError, urllib.error.URLError, http.client.HTTPException) as err:
            with self._lock:
                self.last_ok = False
                self.last_error = str(err)
            return False

        now = self.clock()
        with self._lock:
            self._last_frame = frame_rgb
            self.sent += 1
            self.last_sent_at = now
            self.last_ok = True
            self.last_error = None
        return True
