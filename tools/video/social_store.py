"""Site-own 点赞 / 收藏 / 评价 storage shared by every section (users/<section>_social.json in the data repo).

Before: every tap did a synchronous GitHub PUT of the whole file while holding the lock (~1-2 s per tap, all
users serialized, one commit per like), and every read deep-copied the whole file through JSON.
Now:
- a tap changes memory and returns at once; a debounced write-behind flush (default 20 s) saves all taps
  together, plus a final flush at shutdown;
- reads share one cached snapshot per version (no per-request deep copy);
- a 409/422 on save (file changed elsewhere) re-reads the remote file, merges, and retries once.
State lives in the owning module's `_social` dict, so existing code and tests that reset it keep working.
"""
import atexit
import copy
import json
import logging
import os
import sys
import threading

LOG = logging.getLogger("uvicorn.error")
_stores = []


def _merge(remote, ours):
    """Ours wins; entries only the remote has (written elsewhere) are kept."""
    if not isinstance(remote, dict) or not isinstance(ours, dict):
        return ours
    out = dict(remote)
    for k, v in ours.items():
        out[k] = _merge(remote.get(k), v) if isinstance(v, dict) else v
    return out


class Store:
    def __init__(self, module, filename, lock, loader, delay=None):
        """lock: the module's lock that guards its mutations; loader: the module's _social_load()."""
        self.module, self.filename = module, filename
        self.delay = delay
        self.lock = lock
        self.loader = loader
        self._timer = None
        self._pending = []
        _stores.append(self)

    # The owning module's `_social` dict ({"data", "sha"} + our bookkeeping keys).
    @property
    def state(self):
        return sys.modules[self.module]._social

    def _delay(self):
        if self.delay is not None:
            return self.delay
        return float(os.environ.get("SOCIAL_FLUSH_DELAY", "20"))

    def changed(self, message):
        """Record a change (caller holds self.lock); it is saved by the next flush."""
        st = self.state
        st["ver"] = st.get("ver", 0) + 1
        self._pending.append(message)
        delay = self._delay()
        if delay <= 0:
            self._flush_locked()
            return
        if self._timer is None:
            self._timer = threading.Timer(delay, self.flush)
            self._timer.daemon = True
            self._timer.start()

    def snapshot(self):
        """Read-only view shared by all readers until the next change (do not mutate)."""
        import time as _t
        if self.state.get("data") is None and _t.time() - getattr(self, "_failed_at", 0) < 60:
            return {}                      # load failed recently: don't put a GitHub GET on every request
        try:
            with self.lock:
                data = self.loader()
                st = self.state
                if st.get("snap_ver") != st.get("ver") or st.get("snap") is None:
                    st["snap"], st["snap_ver"] = copy.deepcopy(data), st.get("ver")
                return st["snap"]
        except Exception as exc:
            LOG.warning("%s unavailable: %s", self.filename, type(exc).__name__)
            import time as _t
            self._failed_at = _t.time()
            return {}

    def _prepare(self):
        """Under self.lock: (raw bytes, sha, number of changes) or None when nothing to save."""
        st = self.state
        if not self._pending or st.get("data") is None:
            self._pending.clear()
            return None
        raw = json.dumps(st["data"], ensure_ascii=False, sort_keys=True).encode()
        return raw, st.get("sha"), len(self._pending)

    def _message(self, n):
        return self._pending[0] if n == 1 else f"{self.filename}: {n} changes"

    def _save(self, raw, sha, message):
        """Network part, called without the lock (except in the synchronous delay=0 mode)."""
        import httpx
        import users
        try:
            return users._put(self.filename, raw, sha, message), None
        except httpx.HTTPStatusError as exc:
            if exc.response is None or exc.response.status_code not in (409, 422):
                raise
            remote_raw, remote_sha = users._get(self.filename)
            return None, (json.loads(remote_raw) if remote_raw else {}, remote_sha)

    def _retry_later(self, exc):
        LOG.warning("%s save failed: %s", self.filename, type(exc).__name__)
        if self._timer is None:
            self._timer = threading.Timer(max(self._delay(), 30), self.flush)
            self._timer.daemon = True
            self._timer.start()

    def _flush_locked(self):
        """Synchronous mode (caller holds the lock)."""
        job = self._prepare()
        if not job:
            return
        raw, sha, n = job
        try:
            new_sha, conflict = self._save(raw, sha, self._message(n))
            if conflict:
                new_sha = self._resolve(conflict, self._message(n))
            self.state["sha"] = new_sha
            del self._pending[:n]
        except Exception as exc:
            self._retry_later(exc)

    def _resolve(self, conflict, message):
        import users
        remote, remote_sha = conflict
        st = self.state
        merged = _merge(remote, st["data"])
        st["data"].clear()
        st["data"].update(merged)
        st["ver"] = st.get("ver", 0) + 1
        raw = json.dumps(st["data"], ensure_ascii=False, sort_keys=True).encode()
        return users._put(self.filename, raw, remote_sha, message)

    def flush(self):
        """Timer / shutdown: the GitHub request runs outside the lock, so taps never wait on it."""
        with self.lock:
            self._timer = None
            job = self._prepare()
            if not job:
                return
            raw, sha, n = job
            message = self._message(n)
        try:
            new_sha, conflict = self._save(raw, sha, message)
            with self.lock:
                if conflict:
                    new_sha = self._resolve(conflict, message)
                self.state["sha"] = new_sha
                del self._pending[:n]
        except Exception as exc:
            with self.lock:
                self._retry_later(exc)


def flush_all():
    for s in _stores:
        try:
            s.flush()
        except Exception:
            pass


atexit.register(flush_all)
