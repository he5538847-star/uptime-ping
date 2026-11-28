"""One loader for every data file the app reads from the private mangaindex-data repo.

Each section used to copy the same fetch/refresh code. This module does it once:
- never blocks a request on the network: refresh runs in a background thread, callers get what is loaded;
- cheap change check first (directory listing gives the blob sha), so an unchanged file is not re-downloaded
  and the check can run often (fresh hanime tokens, new crawls show up within minutes, not hours);
- streams the download to disk with a size cap (no whole-file copy in RAM), validates gzip, swaps atomically;
- parses from disk and swaps the parsed object in one assignment (readers never see half a load);
- per-file status for diagnostics / "更新于".
Without EXTERNAL_POP_TOKEN (local dev, tests) it parses the local file synchronously when it changes.
"""
import gzip
import json
import logging
import os
import threading
import time
from pathlib import Path

import httpx

LOG = logging.getLogger("uvicorn.error")
REPO_ENV, DEFAULT_REPO = "EXTERNAL_POP_REPO", "he5538847-star/mangaindex-data"
API = "https://api.github.com/repos/{repo}/contents/{path}"
_registry = {}


def read_gzip_json(path):
    with gzip.open(path, "rt", encoding="utf-8") as f:
        return json.load(f)


class RemoteFile:
    def __init__(self, name, path, local, parse=read_gzip_json, check_every=900, limit=64 << 20,
                 path_env=None, local_env=None, check_env=None, on_load=None):
        self.name = name
        self.path = os.environ.get(path_env, path) if path_env else path
        self.local = Path(os.environ.get(local_env, local) if local_env else local)
        self.parse = parse
        self.check_every = float(os.environ.get(check_env, check_every)) if check_env else float(check_every)
        self.limit = limit
        self.on_load = on_load
        self.value = None
        self.sha = None
        self.loaded_mtime = None
        self.loaded_at = None
        self.checked_at = None
        self.error = None
        self._next = 0.0
        self._busy = False
        self._lock = threading.Lock()
        self._load_lock = threading.Lock()
        self._first = threading.Lock()
        self._fetch_lock = threading.Lock()
        _registry[name] = self

    # ----- public -----
    def get(self):
        """Current parsed value (None until the first load). Never waits on the network."""
        if not os.environ.get("EXTERNAL_POP_TOKEN"):
            self._load_local()
            return self.value
        now = time.time()
        with self._lock:
            due = now >= self._next and not self._busy
            if due:
                self._busy = True
                self._next = now + self.check_every
        if due:
            threading.Thread(target=self._run, daemon=True, name="remote-" + self.name).start()
        if self.value is None and self.local.exists():
            self._load_local()          # a file from an earlier refresh in this container
        return self.value

    def get_blocking(self):
        """Like get(), but the very first load waits (one download shared by all waiting requests)."""
        if self.value is None and os.environ.get("EXTERNAL_POP_TOKEN"):
            with self._first:
                if self.value is None:
                    self.refresh_now()
        return self.get()

    def refresh_now(self):
        """Synchronous check + load (warm-up threads, tests)."""
        with self._lock:
            self._busy = True
            self._next = time.time() + self.check_every
        self._run()
        return self.value

    def status(self):
        return {"name": self.name, "path": self.path, "sha": (self.sha or "")[:7] or None,
                "loaded_at": self.loaded_at, "checked_at": self.checked_at, "error": self.error,
                "loaded": self.value is not None}

    # ----- internals -----
    def _run(self):
        try:
            with self._fetch_lock:      # one download at a time (background refresh vs warm-up)
                self._fetch()
            self._load_local()
        finally:
            with self._lock:
                self._busy = False

    def _headers(self, raw):
        return {"Authorization": "Bearer " + os.environ.get("EXTERNAL_POP_TOKEN", ""),
                "Accept": "application/vnd.github.raw" if raw else "application/vnd.github+json"}

    def _fetch(self):
        token = os.environ.get("EXTERNAL_POP_TOKEN")
        if not token:
            return
        repo = os.environ.get(REPO_ENV, DEFAULT_REPO)
        folder, _, filename = self.path.rpartition("/")
        try:
            with httpx.Client(timeout=httpx.Timeout(60, connect=10), follow_redirects=True) as client:
                listing = client.get(API.format(repo=repo, path=folder), headers=self._headers(False))
                self.checked_at = int(time.time())
                if listing.status_code != 200:
                    raise RuntimeError(f"listing HTTP {listing.status_code}")
                entry = next((x for x in listing.json() if isinstance(x, dict) and x.get("name") == filename), None)
                if entry is None:
                    raise RuntimeError("file missing")
                if entry.get("sha") and entry["sha"] == self.sha and self.local.exists():
                    self.error = None
                    return
                part = self.local.with_name(self.local.name + ".part")
                self.local.parent.mkdir(parents=True, exist_ok=True)
                size = 0
                with client.stream("GET", API.format(repo=repo, path=self.path), headers=self._headers(True)) as r:
                    if r.status_code != 200:
                        raise RuntimeError(f"download HTTP {r.status_code}")
                    with part.open("wb") as f:
                        for chunk in r.iter_bytes():
                            size += len(chunk)
                            if size > self.limit:
                                raise RuntimeError("file over size limit")
                            f.write(chunk)
                with part.open("rb") as f:
                    if self.path.endswith(".gz") and f.read(2) != b"\x1f\x8b":
                        part.unlink(missing_ok=True)
                        raise RuntimeError("not gzip")
                part.replace(self.local)
                self.sha = entry.get("sha")
                self.error = None
        except Exception as exc:  # network trouble never breaks the app; keep serving what is loaded
            self.error = str(exc) if isinstance(exc, RuntimeError) else type(exc).__name__
            LOG.warning("remote data %s: %s", self.name, self.error)

    def _load_local(self):
        with self._load_lock:
            self._load_locked()

    def _load_locked(self):
        try:
            st = self.local.stat()
        except FileNotFoundError:
            return
        mtime = (st.st_mtime_ns, st.st_size)
        if mtime == self.loaded_mtime:
            return
        try:
            value = self.parse(self.local)
            if self.on_load:
                value = self.on_load(value)
        except Exception as exc:
            self.error = "unreadable: " + type(exc).__name__
            LOG.warning("remote data %s unreadable: %s", self.name, exc)
            self.loaded_mtime = mtime   # don't re-parse a broken file on every request
            return
        self.value = value
        self.loaded_mtime = mtime
        self.loaded_at = int(time.time())


def status():
    return [f.status() for f in _registry.values()]
