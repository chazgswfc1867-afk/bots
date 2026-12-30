"""Cursor-safe transport for STREAM_TICKS as a capped Redis Stream.

Bot S writes each tick as XADD ... MAXLEN ~ 5000 * data <json>.
Every reader keeps its own stream ID and starts at 0-0, preserving the previous
behavior of reading all retained ticks when a bot starts. Full history remains
in Bot S's local JSONL archive.
"""
import time
from collections import deque

from redis.exceptions import ResponseError

STREAM_TICKS = "STREAM_TICKS"
STREAM_TICKS_MAX = 5000
TICK_READ_BATCH = 200

_last_error_log = {}


def _text(value):
    return value.decode("utf-8") if isinstance(value, bytes) else value


def _raise_stream_error(label, exc):
    if isinstance(exc, ResponseError):
        message = str(exc)
        if "WRONGTYPE" in message:
            detail = (
                f"ERROR: {STREAM_TICKS} is not a Redis Stream (possibly the legacy list). "
                "Nothing was deleted or converted. Save and remove the old key while all "
                "bots are stopped, then start matching versions of all bots."
            )
        else:
            detail = f"ERROR: Redis rejected an operation on {STREAM_TICKS}: {message}"
        now = time.monotonic()
        if now - _last_error_log.get(label, -1000.0) >= 5.0:
            _last_error_log[label] = now
            print(f"[{label}] {detail}")
        raise ResponseError(detail) from exc
    raise exc


def check_tick_stream(client, label="Bot S"):
    """Warn at startup if the key has an incompatible type; never modify it."""
    kind = _text(client.type(STREAM_TICKS))
    if kind not in ("none", "stream"):
        print(
            f"[{label}] ERROR: {STREAM_TICKS} has type '{kind}', expected a Redis Stream. "
            "Nothing was deleted or converted. Save and remove the old key while all "
            "bots are stopped, then start matching versions of all bots."
        )
        return False
    return True


def append_ticks(client, batch):
    """Append a batch in order with approximately bounded retention."""
    if not batch:
        return
    try:
        pipe = client.pipeline(transaction=False)
        try:
            for raw in batch:
                pipe.xadd(
                    STREAM_TICKS,
                    {"data": raw},
                    id="*",
                    maxlen=STREAM_TICKS_MAX,
                    approximate=True,
                )
            pipe.execute()
        finally:
            close = getattr(pipe, "reset", None)
            if close is not None:
                close()
    except ResponseError as exc:
        _raise_stream_error("Bot S", exc)


def _entries(response):
    if not response:
        return []
    if isinstance(response, dict):
        groups = list(response.items())
    else:
        groups = list(response)
    result = []
    for key, entries in groups:
        if _text(key) != STREAM_TICKS:
            continue
        for entry_id, fields in entries or []:
            fields = fields or {}
            raw = fields.get("data")
            if raw is None:
                raw = fields.get(b"data")
            result.append((_text(entry_id), _text(raw)))
    return result


class TickStreamReader:
    """Independent, non-destructive reader with its own monotonic cursor."""

    def __init__(self, label, count=TICK_READ_BATCH):
        self.label = label
        self.count = count
        self.last_id = "0-0"
        self.buffer = deque()

    def _fetch(self, client):
        try:
            response = client.xread(
                {STREAM_TICKS: self.last_id},
                count=self.count,
            )
        except ResponseError as exc:
            _raise_stream_error(self.label, exc)
        entries = _entries(response)
        if entries:
            self.buffer.extend(raw for _, raw in entries)
            self.last_id = entries[-1][0]
        return len(entries)

    def read_one(self, client):
        """Return (found, raw), fetching another batch only when the buffer is empty."""
        if not self.buffer:
            self._fetch(client)
        if self.buffer:
            return True, self.buffer.popleft()
        return False, None

    def iter_available(self, client):
        """Yield a bounded cycle of ticks so callers still run periodic work."""
        yielded = 0
        limit = STREAM_TICKS_MAX + 1000
        while yielded < limit:
            if self.buffer:
                # Resume ticks left buffered by an interrupted Bot E cycle.
                while self.buffer and yielded < limit:
                    yielded += 1
                    yield self.buffer.popleft()
                continue
            fetched = self._fetch(client)
            if not fetched:
                return
            while self.buffer and yielded < limit:
                yielded += 1
                yield self.buffer.popleft()
            if fetched < self.count:
                return

    def read_all(self, client):
        """Collect available ticks, preserving earlier pages if a later read fails."""
        items = []
        try:
            items.extend(self.iter_available(client))
        except Exception:
            if not items:
                raise
            # Put collected items back so a failed Bot D cycle cannot silently drop them.
            self.buffer.extendleft(reversed(items))
            raise
        return items
