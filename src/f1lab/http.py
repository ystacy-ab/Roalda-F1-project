"""HTTP client with retries, exponential backoff, Retry-After handling and client-side rate limiting."""
from __future__ import annotations

import logging
import random
import threading
import time
from typing import Any

import requests

log = logging.getLogger(__name__)


class NotFound(Exception):
    pass


class RateLimitedClient:
    def __init__(self, min_interval_s: float = 0.0, max_retries: int = 6, timeout: int = 60,
                 user_agent: str = "f1-strategy-lab/0.1 (university project)"):
        self.min_interval_s = min_interval_s
        self.max_retries = max_retries
        self.timeout = timeout
        self._lock = threading.Lock()
        self._next_ok = 0.0
        self._local = threading.local()
        self.user_agent = user_agent

    @property
    def session(self) -> requests.Session:
        s = getattr(self._local, "s", None)
        if s is None:
            s = requests.Session()
            s.headers["User-Agent"] = self.user_agent
            adapter = requests.adapters.HTTPAdapter(pool_connections=32, pool_maxsize=32)
            s.mount("https://", adapter)
            self._local.s = s
        return s

    def _throttle(self) -> None:
        if self.min_interval_s <= 0:
            return
        with self._lock:
            now = time.monotonic()
            wait = self._next_ok - now
            self._next_ok = max(now, self._next_ok) + self.min_interval_s
        if wait > 0:
            time.sleep(wait)

    def get(self, url: str, params: dict | None = None) -> requests.Response:
        last_exc: Exception | None = None
        for attempt in range(self.max_retries + 1):
            self._throttle()
            try:
                r = self.session.get(url, params=params, timeout=self.timeout)
            except requests.RequestException as exc:  # network error -> retry
                last_exc = exc
                r = None
            if r is not None:
                if r.status_code == 404:
                    raise NotFound(url)
                if r.status_code < 400:
                    return r
                if r.status_code not in (408, 425, 429, 500, 502, 503, 504):
                    r.raise_for_status()
                last_exc = requests.HTTPError(f"{r.status_code} for {url}")
                retry_after = r.headers.get("Retry-After")
                if retry_after and retry_after.isdigit():
                    time.sleep(min(int(retry_after), 120))
                    continue
            backoff = min(60.0, (2 ** attempt) + random.random())
            log.debug("retry %s in %.1fs (%s)", url, backoff, last_exc)
            time.sleep(backoff)
        raise RuntimeError(f"giving up on {url}: {last_exc}")

    def get_json(self, url: str, params: dict | None = None) -> Any:
        return self.get(url, params).json()

    def get_bytes(self, url: str) -> bytes:
        return self.get(url).content
