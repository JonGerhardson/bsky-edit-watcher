#!/usr/bin/env python3
# /// script
# requires-python = ">=3.10"
# dependencies = [
#   "websockets>=13",
#   "httpx>=0.27",
# ]
# ///
"""Watch the Bluesky firehose and scrape every post that gets edited.

How it works
------------
Editing a post rewrites its `app.bsky.feed.post` record, which shows up on the
firehose as an `update` operation. This tool

1. tails Jetstream (Bluesky's JSON firehose), filtered to post records,
2. records every `update` op it sees (the edited record is in the event),
3. scrapes the post's version history from the AppView with
   `app.bsky.feed.getPostVersions`, and
4. remembers newly created posts for half an hour, so the previous text is
   also known straight from the firehose without any API call.

The AppView only lists an edit as a version when it accepts it: the text
changed and the embed did not. Updates that also change the embed (link
previews, bridged posts) never appear in the official history, though the
repository has the new record. Those are still recorded here, from the
firehose, with the last accepted version as their "before".

Everything lands in one SQLite database. The stream position is saved
continuously, so restarting picks up where the last run stopped. Delivery is
at-least-once; edits are keyed by (did, rev, rkey) and never stored twice.

Usage
-----
    uv run bsky_edit_history.py watch                # tail the firehose (default command)
    uv run bsky_edit_history.py watch --since 6h     # replay the last 6 hours, then go live
    uv run bsky_edit_history.py stats
    uv run bsky_edit_history.py show --limit 50
    uv run bsky_edit_history.py scrape --uri at://did:plc:.../app.bsky.feed.post/3...

Also works with a plain `python3` when `websockets` and `httpx` are installed.
"""

from __future__ import annotations

import argparse
import asyncio
import calendar
import collections
import csv
import json
import os
import re
import signal
import socket
import sqlite3
import sys
import time
import unicodedata
from datetime import datetime, timezone
from typing import Any
from urllib.parse import parse_qsl, quote, urlencode, urlsplit

try:
    import httpx
    from websockets.asyncio.client import connect
    from websockets.exceptions import WebSocketException
except ImportError as exc:  # stats and show still work without the dependencies
    httpx = connect = WebSocketException = None  # type: ignore[assignment]
    IMPORT_ERROR = exc

VERSION = "1.1.0"
SCHEMA_VERSION = 2                # stored in PRAGMA user_version; bump when SCHEMA changes
POST = "app.bsky.feed.post"
APPVIEW = "https://public.api.bsky.app"
UA = f"bsky-edit-history/{VERSION}"
V2_PATH = "/xrpc/network.bsky.jetstream.subscribeEvents"
DEFAULT_URLS = [
    "wss://jetstream.us-east.bsky.network" + V2_PATH,
    "wss://jetstream.us-west.bsky.network" + V2_PATH,
]
V2_COMMIT = "network.bsky.jetstream.subscribeEvents#commit"
V2_INFO = "network.bsky.jetstream.subscribeEvents#info"
DEFAULT_DB = os.environ.get("BSKY_EDITS_DB") or os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "bsky_edits.db")
# How long recently created posts are remembered (in memory, roughly 1.2 kB each at busy
# hours, so about 150 MB) so the previous text of an edit is known from the firehose alone.
# Every edit seen so far that lacked an AppView history came within a quarter hour of posting.
DEFAULT_CACHE_HOURS = 0.25
REMEMBER_MAX = 150_000             # never hold more posts than this, whatever the network's rate
                                  # (bursts of over a thousand posts a second do occur); ~250 MB
# Cap on the socket's receive buffer. Linux otherwise grows it to tens of MB during a replay,
# and a Jetstream keepalive ping (every 30s, 5s to answer) then has to wait behind all that
# queued data, which gets the connection dropped. A few MB is far more than this tool can
# process in a round trip, so nothing is lost.
RCVBUF = 2 << 20
COMMIT_SECONDS = 5.0              # write pending data and the cursor together, this often
TX_GAP = 0.15                     # after each commit, leave the database free this long, so
                                  # another process can write (show/scrape) without timing out
REWIND_US = 5_000_000            # overlap when resuming on a time cursor
IDLE_TIMEOUT = 300               # seconds without a frame before reconnecting
SCRAPE_DELAY = 2.0               # wait after an edit before asking the AppView (its CDN caches 5s)
RETRY_DELAYS = [7, 25, 90, 300, 900, 3600]   # transient problems (network, 5xx, 429), seconds
FINAL_DELAYS = [7, 25]           # then give up: the AppView is not going to change its answer
# What `not_indexed` means once retries run out. The AppView only records an edit as a new
# version when the text changes and the embed does not; other updates never appear in its
# history, though the repository (and the firehose) has the new record.
FINAL_LABELS = {"not_indexed": "not_accepted_by_appview"}
HOUR = 3_600_000_000
DEBUG = bool(os.environ.get("BSKY_EDITS_DEBUG"))   # log every scrape attempt

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT);

-- One row per post that has been seen being edited. Posts that were only created
-- are remembered in memory for a while, not here: filing hundreds of posts a second
-- into an index keyed by URI rewrote several disk pages for each one.
CREATE TABLE IF NOT EXISTS posts (
    uri               TEXT PRIMARY KEY,
    did               TEXT NOT NULL,
    rkey              TEXT NOT NULL,
    handle            TEXT,
    created_at        TEXT,
    created_us        INTEGER,
    first_seen_us     INTEGER,
    last_seen_us      INTEGER,
    current_cid       TEXT,
    current_text      TEXT,
    edit_count        INTEGER NOT NULL DEFAULT 0,
    last_edited_us    INTEGER,
    deleted_at        TEXT,
    deleted_us        INTEGER,
    needs_scrape      INTEGER NOT NULL DEFAULT 0,
    scrape_attempts   INTEGER NOT NULL DEFAULT 0,
    next_scrape_at    REAL,
    last_scrape_at    TEXT,
    last_scrape_error TEXT
);
DROP INDEX IF EXISTS posts_unedited_seen;
CREATE INDEX IF NOT EXISTS posts_scrape ON posts(needs_scrape);

-- One row per `update` op seen on the firehose. (did, rev, rkey) identifies a
-- repo mutation uniquely, which makes redelivered events harmless.
CREATE TABLE IF NOT EXISTS edits (
    did             TEXT NOT NULL,
    rev             TEXT NOT NULL,
    rkey            TEXT NOT NULL,
    uri             TEXT NOT NULL,
    seq             INTEGER,
    host            TEXT,
    time            TEXT NOT NULL,
    time_us         INTEGER NOT NULL,
    cid             TEXT,
    created_at      TEXT,
    edit_delay_us   INTEGER,
    text_after      TEXT NOT NULL,
    prev_cid        TEXT,
    prev_text       TEXT,
    record_after    TEXT NOT NULL,
    reply_root_uri  TEXT,
    embed_type      TEXT,
    captured_at     TEXT NOT NULL,
    UNIQUE (did, rev, rkey)
);
CREATE INDEX IF NOT EXISTS edits_time ON edits(time_us);
CREATE INDEX IF NOT EXISTS edits_uri ON edits(uri);

-- One row per version returned by app.bsky.feed.getPostVersions.
CREATE TABLE IF NOT EXISTS versions (
    uri             TEXT NOT NULL,
    cid             TEXT NOT NULL,
    did             TEXT NOT NULL,
    version_no      INTEGER NOT NULL,      -- 0 = original, 1 = first accepted edit, ...
    parent_cid      TEXT,                  -- the version this one replaced
    edited_at       TEXT,                  -- when the AppView indexed this version
    indexed_at      TEXT,
    text            TEXT NOT NULL,
    changed_fields  TEXT,                  -- JSON array of record keys that differ from the parent
    like_count      INTEGER,
    reply_count     INTEGER,
    repost_count    INTEGER,
    quote_count     INTEGER,
    handle          TEXT,
    post_view       TEXT NOT NULL,         -- full postView JSON as scraped
    scraped_at      TEXT NOT NULL,
    PRIMARY KEY (uri, cid)
);
CREATE INDEX IF NOT EXISTS versions_did ON versions(did);

-- Times when the watcher could not resume where it left off.
CREATE TABLE IF NOT EXISTS gaps (
    start_us INTEGER NOT NULL,
    end_us   INTEGER NOT NULL,
    host     TEXT,
    reason   TEXT,
    PRIMARY KEY (start_us, end_us)
);

-- `text_before` comes from whichever source has it, in order of directness: the AppView
-- version this edit replaced, the firehose's own memory of the post, or failing those the
-- last AppView version that predates the edit.
DROP VIEW IF EXISTS edit_history;
CREATE VIEW edit_history AS
SELECT
    e.uri              AS uri,
    e.did              AS did,
    p.handle           AS handle,
    e.time             AS edit_time,
    e.time_us          AS edit_time_us,
    e.created_at       AS created_at,
    e.edit_delay_us    AS edit_delay_us,
    v.version_no       AS version_no,
    v.edited_at        AS edited_at,
    v.changed_fields   AS changed_fields,
    COALESCE(pv.text, e.prev_text, (
        SELECT v2.text FROM versions v2
        WHERE v2.uri = e.uri AND COALESCE(v2.edited_at, v2.indexed_at) <= e.time
        ORDER BY v2.version_no DESC LIMIT 1)) AS text_before,
    CASE
        WHEN pv.cid IS NOT NULL THEN 'appview'
        WHEN e.prev_text IS NOT NULL THEN 'firehose'
        WHEN EXISTS (SELECT 1 FROM versions v2 WHERE v2.uri = e.uri
                     AND COALESCE(v2.edited_at, v2.indexed_at) <= e.time) THEN 'appview_prior'
    END AS before_source,
    COALESCE(v.text, e.text_after)  AS text_after,
    CASE WHEN v.cid IS NULL THEN 'firehose' ELSE 'appview' END AS source,
    p.edit_count       AS edit_count,
    p.deleted_at       AS deleted_at,
    e.reply_root_uri   AS reply_root_uri,
    e.embed_type       AS embed_type,
    p.needs_scrape     AS needs_scrape,
    p.last_scrape_error AS scrape_error,
    e.record_after     AS record_after,
    v.post_view        AS after_view,
    COALESCE(pv.post_view, (
        SELECT v2.post_view FROM versions v2
        WHERE v2.uri = e.uri AND COALESCE(v2.edited_at, v2.indexed_at) <= e.time
        ORDER BY v2.version_no DESC LIMIT 1)) AS before_view
FROM edits e
LEFT JOIN posts p    ON p.uri = e.uri
LEFT JOIN versions v ON v.uri = e.uri AND v.cid = e.cid
LEFT JOIN versions pv ON pv.uri = e.uri AND pv.cid = v.parent_cid;
"""

# A row exists only once a post has been seen being edited. The counter and scrape flag
# are updated for every newly recorded edit, including one older than what is already
# known (history replayed into a database that holds newer state); only the "current"
# fields are protected from being rolled back by such an event.
UPSERT_EDITED = """
INSERT INTO posts (uri, did, rkey, created_at, created_us, first_seen_us, last_seen_us,
                   current_cid, current_text, edit_count, last_edited_us, needs_scrape)
VALUES (:uri, :did, :rkey, :created_at, :created_us, :t, :t, :cid, :text, 1, :t, 1)
ON CONFLICT (uri) DO UPDATE SET
    created_at      = COALESCE(posts.created_at, excluded.created_at),
    created_us      = COALESCE(posts.created_us, excluded.created_us),
    first_seen_us   = MIN(posts.first_seen_us, excluded.first_seen_us),
    last_seen_us    = MAX(posts.last_seen_us, excluded.last_seen_us),
    current_cid     = CASE WHEN excluded.last_seen_us >= posts.last_seen_us
                           THEN excluded.current_cid ELSE posts.current_cid END,
    current_text    = CASE WHEN excluded.last_seen_us >= posts.last_seen_us
                           THEN excluded.current_text ELSE posts.current_text END,
    deleted_at      = CASE WHEN excluded.last_seen_us >= posts.last_seen_us
                           THEN NULL ELSE posts.deleted_at END,
    deleted_us      = CASE WHEN excluded.last_seen_us >= posts.last_seen_us
                           THEN NULL ELSE posts.deleted_us END,
    edit_count      = posts.edit_count + :inc,
    last_edited_us  = MAX(COALESCE(posts.last_edited_us, 0), excluded.last_edited_us),
    needs_scrape    = CASE WHEN :inc = 1 THEN 1 ELSE posts.needs_scrape END,
    scrape_attempts = CASE WHEN :inc = 1 THEN 0 ELSE posts.scrape_attempts END,
    next_scrape_at  = CASE WHEN :inc = 1 THEN NULL ELSE posts.next_scrape_at END
"""

INSERT_EDIT = """
INSERT OR IGNORE INTO edits (did, rev, rkey, uri, seq, host, time, time_us, cid, created_at,
                             edit_delay_us, text_after, prev_cid, prev_text, record_after,
                             reply_root_uri, embed_type, captured_at)
VALUES (:did, :rev, :rkey, :uri, :seq, :host, :time, :t, :cid, :created_at,
        :delay, :text, :prev_cid, :prev_text, :record, :root, :embed, :captured)
"""

PUT_VERSION = """
INSERT INTO versions (uri, cid, did, version_no, parent_cid, edited_at, indexed_at, text,
                      changed_fields, like_count, reply_count, repost_count, quote_count,
                      handle, post_view, scraped_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (uri, cid) DO UPDATE SET
    version_no = excluded.version_no, parent_cid = excluded.parent_cid,
    edited_at = excluded.edited_at,   indexed_at = excluded.indexed_at,
    text = excluded.text,             changed_fields = excluded.changed_fields,
    like_count = excluded.like_count, reply_count = excluded.reply_count,
    repost_count = excluded.repost_count, quote_count = excluded.quote_count,
    handle = excluded.handle,         post_view = excluded.post_view,
    scraped_at = excluded.scraped_at
"""

SCRAPE_DONE = """UPDATE posts SET needs_scrape = 0, scrape_attempts = 0, next_scrape_at = NULL,
                  last_scrape_at = ?, last_scrape_error = NULL, handle = COALESCE(?, handle)
                  WHERE uri = ?"""


# --------------------------------------------------------------------------- time helpers

_ISO_RE = re.compile(
    r"^(\d{4})-(\d\d)-(\d\d)[Tt ](\d\d):(\d\d):(\d\d)(?:\.(\d+))?(Z|z|[+-]\d\d:?\d\d)?$")
_UNITS = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}


def now_us() -> int:
    return time.time_ns() // 1000


def iso_to_us(value: Any) -> int | None:
    """RFC 3339 timestamp -> integer unix microseconds (None if unparseable)."""
    if not isinstance(value, str):
        return None
    m = _ISO_RE.match(value)
    if not m:
        return None
    frac = int((m.group(7) or "0")[:6].ljust(6, "0"))
    try:
        secs = calendar.timegm(tuple(int(m.group(i)) for i in range(1, 7)))
    except (ValueError, OverflowError):
        return None
    us = secs * 1_000_000 + frac
    tz = m.group(8)
    if tz and tz not in ("Z", "z"):
        sign = 1 if tz[0] == "+" else -1
        us -= sign * (int(tz[1:3]) * 3600 + int(tz[-2:]) * 60) * 1_000_000
    return us


def us_to_iso(us: int) -> str:
    secs, rem = divmod(int(us), 1_000_000)
    return datetime.fromtimestamp(secs, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S") + f".{rem:06d}Z"


def parse_duration(text: str) -> int | None:
    """A length of time as microseconds: '90', '90s', '30m', '6h', '2d', '1w', '1h30m'."""
    text = text.strip()
    if re.fullmatch(r"\d+(?:\.\d+)?", text):
        return int(float(text) * 1e6)
    if not re.fullmatch(r"(?:\d+(?:\.\d+)?\s*[wdhms]\s*)+", text, re.I):
        return None
    parts = re.findall(r"(\d+(?:\.\d+)?)\s*([wdhms])", text, re.I)
    return int(sum(float(n) * _UNITS[u.lower()] for n, u in parts) * 1e6)


def parse_since(text: str) -> int | None:
    """A point in time as unix microseconds, for `--since`: a timestamp as given, or a
    duration ('20m', '6h') counted back from now."""
    at = iso_to_us(text)
    if at is not None:
        return at
    length = parse_duration(text)
    return None if length is None else now_us() - length


def fmt_dur(us: int | None) -> str:
    if us is None:
        return "-"
    secs = us / 1e6
    if secs >= 86400:
        return f"{secs / 86400:.1f}d"
    if secs >= 3600:
        return f"{secs / 3600:.1f}h"
    if secs >= 60:
        return f"{secs / 60:.1f}m"
    return f"{secs:.0f}s"


def fmt_time(iso: str | None) -> str:
    """'2026-12-17T19:21:41.684897Z' -> '2026-12-17 19:21:41' (UTC)."""
    return iso[:19].replace("T", " ") if iso else "-"


# --------------------------------------------------------------------------- display helpers

_ZERO_WIDTH = {"\u200d", "\ufe0e", "\ufe0f"}  # ZWJ and variation selectors
_MODIFIERS = range(0x1F3FB, 0x1F400)            # Fitzpatrick skin-tone modifiers


def _char_width(ch: str) -> int:
    if ch in _ZERO_WIDTH or ord(ch) in _MODIFIERS or unicodedata.combining(ch):
        return 0
    return 2 if unicodedata.east_asian_width(ch) in ("W", "F") else 1


def _joins(ch: str) -> bool:
    """True for characters that must not be separated from the one before them."""
    return bool(ch) and (ch in _ZERO_WIDTH or ord(ch) in _MODIFIERS
                         or bool(unicodedata.combining(ch)))


def show_flags(row: sqlite3.Row) -> str:
    """Single-letter markers explaining an edit's state in `show` output."""
    pending = bool(row["needs_scrape"])
    failed = bool(row["scrape_error"]) and not pending
    return " ".join(f for f, on in (
        ("D", row["deleted_at"]), ("P", pending), ("!", failed),
        ("F", row["source"] == "firehose" and not pending and not failed)) if on)


def disp_width(text: str) -> int:
    return sum(_char_width(ch) for ch in text)


def clip(text: Any, width: int) -> str:
    """Collapse to one line and cut to `width` display columns without splitting emoji."""
    s = " ".join(str(text if text is not None else "").split())
    out: list[str] = []
    col = 0
    for i, ch in enumerate(s):
        nxt = s[i + 1] if i + 1 < len(s) else ""
        if col + _char_width(ch) > width and not (
                _joins(ch) or (out and _joins(out[-1])) or _joins(nxt)):
            return "".join(out) + "…"
        out.append(ch)
        col += _char_width(ch)
    return "".join(out)


def pad(text: Any, width: int) -> str:
    s = clip(text, width)
    return s + " " * max(0, width - disp_width(s))


def log(msg: str) -> None:
    print(f"{datetime.now(timezone.utc).strftime('%H:%M:%S')} {msg}", file=sys.stderr, flush=True)


def need_deps() -> None:
    if httpx is None:
        sys.exit(f"missing dependency: {IMPORT_ERROR}. Run this with "
                 f"`uv run {os.path.basename(sys.argv[0])}` or `pip install websockets httpx`.")


# --------------------------------------------------------------------------- storage

class Store:
    def __init__(self, path: str, create: bool = True):
        self.path = os.path.abspath(path)
        if create:
            os.makedirs(os.path.dirname(self.path), exist_ok=True)
            # isolation_level=None: autocommit; multi-statement units use explicit BEGIN.
            self.conn = sqlite3.connect(self.path, isolation_level=None)
            self.conn.execute("PRAGMA journal_mode=WAL")
            self.conn.execute("PRAGMA synchronous=NORMAL")
            self.conn.execute("PRAGMA busy_timeout=10000")
            if self.conn.execute("PRAGMA user_version").fetchone()[0] < SCHEMA_VERSION:
                self.conn.executescript(SCHEMA)
                self.conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
        else:
            # Reading never creates or changes anything, so it is safe alongside a watcher.
            try:
                self.conn = sqlite3.connect("file:" + quote(self.path) + "?mode=ro",
                                            uri=True, isolation_level=None, timeout=10)
                present = self.conn.execute(
                    "SELECT COUNT(*) FROM sqlite_master WHERE name IN ('edits', 'posts', "
                    "'versions', 'edit_history')").fetchone()[0]
            except sqlite3.OperationalError:
                present = 0
            if present != 4:
                sys.exit(f"no collected data at {self.path}: run `watch` first")
        self.conn.row_factory = sqlite3.Row

    def get_meta(self, key: str, default: str | None = None) -> str | None:
        row = self.conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return row[0] if row else default

    def set_meta(self, items: dict[str, Any]) -> None:
        self.conn.executemany(
            "INSERT INTO meta (key, value) VALUES (?, ?) "
            "ON CONFLICT (key) DO UPDATE SET value = excluded.value",
            [(k, None if v is None else str(v)) for k, v in items.items()])

    def size_bytes(self) -> int:
        total = 0
        for suffix in ("", "-wal", "-shm"):
            try:
                total += os.path.getsize(self.path + suffix)
            except OSError:
                pass
        return total


def changed_fields(a: Any, b: Any) -> str | None:
    """JSON array of top-level record keys whose value differs between a and b."""
    if not isinstance(a, dict) or not isinstance(b, dict):
        return None
    return json.dumps(sorted(k for k in set(a) | set(b) if a.get(k) != b.get(k)),
                      ensure_ascii=False, separators=(",", ":"))


def version_rows(uri: str, did: str, versions: list, scraped_at: str) -> list[tuple]:
    """Turn a getPostVersions response (newest first) into rows for the versions table."""
    clean = [v for v in versions if isinstance(v, dict) and v.get("cid")]
    rows = []
    for i, v in enumerate(clean):
        record = v.get("record") if isinstance(v.get("record"), dict) else {}
        parent = clean[i + 1] if i + 1 < len(clean) else None
        author = v.get("author") if isinstance(v.get("author"), dict) else {}
        rows.append((
            uri, v["cid"], did, len(clean) - 1 - i, parent["cid"] if parent else None,
            v.get("editedAt"), v.get("indexedAt"), record.get("text") or "",
            changed_fields(record, parent.get("record")) if parent else None,
            v.get("likeCount"), v.get("replyCount"), v.get("repostCount"), v.get("quoteCount"),
            author.get("handle"),
            json.dumps(v, ensure_ascii=False, separators=(",", ":")), scraped_at))
    return rows


# --------------------------------------------------------------------------- endpoints

class Endpoint:
    """A Jetstream endpoint: v2 (`/xrpc/network.bsky.jetstream.subscribeEvents`, default) or
    the legacy v1 `/subscribe`."""

    def __init__(self, url: str):
        if "://" not in url:
            url = "wss://" + url
        parts = urlsplit(url)
        if parts.scheme not in ("ws", "wss") or not parts.netloc:
            raise ValueError(f"not a websocket URL: {url!r}")
        self.secure = parts.scheme == "wss"
        self.host = parts.netloc
        self.path = parts.path or V2_PATH
        self.v1 = self.path.rstrip("/").endswith("/subscribe")
        self.params: dict[str, str] = dict(parse_qsl(parts.query))
        self.params.pop("cursor", None)
        if self.v1:  # the filters this tool depends on; other user parameters are kept
            self.params.setdefault("wantedCollections", POST)
        else:
            self.params.setdefault("collections", POST)
            self.params.setdefault("kinds", "commit")

    def url(self, cursor: int | None = None) -> str:
        params = list(self.params.items())
        if cursor is not None:
            params.append(("cursor", cursor))
        return f"{'wss' if self.secure else 'ws'}://{self.host}{self.path}?{urlencode(params)}"

    def __str__(self) -> str:
        return self.host


class CursorRejected(Exception):
    """The cursor is older than Jetstream's retention floor."""


class BadRequest(Exception):
    """Jetstream rejected the query parameters (HTTP 400 InvalidRequest)."""


async def open_stream(url: str):
    """Open the WebSocket, naming the handshake failures we know how to handle."""
    try:
        ws = await connect(url, max_size=32 << 20, open_timeout=20, ping_interval=20,
                           ping_timeout=30, close_timeout=5, user_agent_header=UA)
    except WebSocketException as exc:
        response = getattr(exc, "response", None)
        status = getattr(response, "status_code", None) or getattr(response, "http_status", None)
        body = getattr(response, "body", None) or b""
        text = body.decode("utf-8", "replace") if isinstance(body, (bytes, bytearray)) else str(body)
        if status == 400 and '"CursorTooOld"' in text:
            raise CursorRejected(text) from exc
        if status == 400 and '"InvalidRequest"' in text:
            raise BadRequest(text) from exc
        raise
    transport = getattr(ws, "transport", None)
    sock = transport.get_extra_info("socket") if transport is not None else None
    if sock is not None:
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, RCVBUF)
        except OSError:
            pass  # not supported on this platform: the default buffer will do
    return ws


# --------------------------------------------------------------------------- AppView scraper

class Scraper:
    """Fetches version histories from the AppView, one request at a time, with retries."""

    def __init__(self, store: Store | None, rate: float = 4.0):
        self.store = store
        self.interval = 1.0 / rate if rate > 0 else 0.0
        self.client = httpx.AsyncClient(
            base_url=APPVIEW, headers={"User-Agent": UA, "Accept": "application/json"},
            timeout=httpx.Timeout(20.0), limits=httpx.Limits(max_connections=4))
        self.queue: asyncio.Queue = asyncio.Queue()
        self.queued: set[str] = set()          # waiting to be fetched
        self.sleeping: dict[str, float] = {}   # uri -> monotonic time of its next attempt
        self.next_at = 0.0
        self.pause_until = 0.0
        self.ok = self.retries = self.failed = 0
        self.reasons: collections.Counter = collections.Counter()   # why fetches were retried

    def pending(self) -> int:
        return len(self.queued) + len(self.sleeping)

    def _waiting(self, uri: str) -> bool:
        return uri in self.queued or uri in self.sleeping

    def wake(self, uri: str, delay: float = 0.0) -> None:
        """Schedule a fetch of `uri` (sooner than any attempt already scheduled)."""
        if uri in self.queued:
            return
        if delay <= 0:
            self.sleeping.pop(uri, None)
            self.queued.add(uri)
            self.queue.put_nowait(uri)
        else:
            self.sleeping[uri] = min(self.sleeping.get(uri, float("inf")), time.monotonic() + delay)

    def reschedule_pending(self, retry_failed: bool = False) -> int:
        """Queue edits whose history is not scraped yet (called at startup)."""
        assert self.store is not None
        if retry_failed:
            self.store.conn.execute("""
                UPDATE posts SET needs_scrape = 1, scrape_attempts = 0, next_scrape_at = NULL
                WHERE edit_count > 0 AND needs_scrape = 0 AND last_scrape_error IS NOT NULL
                  AND last_scrape_error <> 'deleted_before_scrape'
                  AND NOT EXISTS (SELECT 1 FROM versions v WHERE v.uri = posts.uri
                                  AND v.cid = posts.current_cid)""")
        rows = self.store.conn.execute(
            "SELECT uri, next_scrape_at FROM posts WHERE needs_scrape = 1").fetchall()
        now = time.time()
        for row in rows:
            self.wake(row["uri"], (row["next_scrape_at"] or 0) - now)
        return len(rows)

    async def fetch(self, uri: str) -> tuple[str, Any]:
        """Call getPostVersions. Returns (kind, payload), kind being one of
        ok / not_found / invalid / rate_limited / http_error / network_error."""
        try:
            r = await self.client.get("/xrpc/app.bsky.feed.getPostVersions", params={"uri": uri})
        except httpx.HTTPError as exc:
            return "network_error", f"{type(exc).__name__}: {exc}"
        try:
            body = r.json()
        except ValueError:
            body = {}
        err = body.get("error") if isinstance(body, dict) else None
        if r.status_code == 200 and isinstance(body, dict) and isinstance(body.get("versions"), list):
            return "ok", body
        if err == "NotFound":        # deleted or never indexed (returned as 400 NotFound)
            return "not_found", body.get("message")
        if err == "InvalidRequest":
            return "invalid", body.get("message")
        if r.status_code == 429 or err == "RateLimitExceeded":
            return "rate_limited", (r.headers.get("retry-after"), body.get("message"))
        return "http_error", f"HTTP {r.status_code}: {str(body)[:200]}"

    async def _pace(self) -> None:
        while True:
            now = time.monotonic()
            if self.pause_until > now:
                await asyncio.sleep(self.pause_until - now)
                continue
            wait = self.next_at - now
            if wait <= 0:
                self.next_at = now + self.interval
                return
            await asyncio.sleep(wait)

    async def _tick(self) -> None:
        """Move URIs whose retry time has passed back into the queue."""
        while True:
            await asyncio.sleep(1.0)
            now = time.monotonic()
            for uri, due in list(self.sleeping.items()):
                if due <= now:
                    del self.sleeping[uri]
                    self.queued.add(uri)
                    self.queue.put_nowait(uri)

    async def run(self) -> None:
        ticker = asyncio.create_task(self._tick())
        try:
            while True:
                uri = await self.queue.get()
                self.queued.discard(uri)
                await self.process(uri)
        finally:
            ticker.cancel()

    async def process(self, uri: str) -> None:
        conn = self.store.conn
        row = conn.execute(
            "SELECT did, current_cid, needs_scrape, scrape_attempts, next_scrape_at, last_edited_us, "
            "deleted_us FROM posts WHERE uri = ?", (uri,)).fetchone()
        if not row or not row["needs_scrape"]:
            return
        wait = (row["next_scrape_at"] or 0) - time.time()
        if wait > 0:
            self.sleeping[uri] = time.monotonic() + wait
            return
        await self._pace()
        kind, info = await self.fetch(uri)
        now = us_to_iso(now_us())
        age = (now_us() - row["last_edited_us"]) / 1e6 if row["last_edited_us"] else None
        attempts = row["scrape_attempts"]

        if kind == "ok":
            versions = info["versions"]
            rows = version_rows(uri, row["did"], versions, now)
            cids = {r[1] for r in rows}
            # Joins the watcher's open transaction (nothing awaits in between, so the
            # versions and the flag below are written together with them).
            conn.executemany(PUT_VERSION, rows)
            # Re-read: another edit may have arrived while the request was in flight.
            current = conn.execute("SELECT current_cid FROM posts WHERE uri = ?", (uri,)).fetchone()
            done = current is not None and current[0] in cids
            if done:
                conn.execute(SCRAPE_DONE, (now, rows[0][13] if rows else None, uri))
            if done:
                self.ok += 1
                if DEBUG:
                    log(f"scraped {uri} on attempt {attempts + 1}, {age:.1f}s after the edit")
                return
            why = "not_indexed"     # this version is not in the AppView's history (yet)
        elif kind == "not_found":
            if row["deleted_us"]:  # a delete op was seen: there is nothing left to fetch
                self._give_up(uri, now, "deleted_before_scrape")
                return
            why = "not_found"
        elif kind == "invalid":
            self._give_up(uri, now, f"invalid_uri: {info}")
            return
        elif kind == "rate_limited":
            retry_after = info[0]
            delay = float(retry_after) if retry_after and retry_after.isdigit() else 60.0
            self.pause_until = time.monotonic() + delay
            log(f"AppView rate limit hit; pausing scrapes for {delay:.0f}s")
            self._retry(uri, attempts, now, "rate_limited", delay, age)
            return
        else:
            why = f"{kind}: {info}"
        if not self._waiting(uri):  # otherwise a newer edit already triggered a fresh fetch
            self._retry(uri, attempts, now, why, age=age)

    def _retry(self, uri: str, attempts: int, now: str, why: str, delay: float | None = None,
               age: float | None = None) -> None:
        """`attempts` fetches have failed so far; schedule another, or give up."""
        self.reasons[why] += 1
        if DEBUG:
            log(f"retry {uri} ({why}) on attempt {attempts + 1}, {age:.1f}s after the edit"
                if age is not None else f"retry {uri} ({why}) on attempt {attempts + 1}")
        # A missing version or post is not a passing condition, so do not chase it for hours.
        terminal = why == "not_found" or why in FINAL_LABELS
        schedule = FINAL_DELAYS if terminal else RETRY_DELAYS
        if attempts >= len(schedule):
            self._give_up(uri, now, FINAL_LABELS.get(why, why))
            return
        delay = delay or schedule[attempts]
        self.store.conn.execute(
            "UPDATE posts SET scrape_attempts = ?, next_scrape_at = ?, last_scrape_at = ?, "
            "last_scrape_error = ? WHERE uri = ?", (attempts + 1, time.time() + delay, now, why, uri))
        self.sleeping[uri] = time.monotonic() + delay
        self.retries += 1

    def _give_up(self, uri: str, now: str, why: str) -> None:
        self.store.conn.execute(
            "UPDATE posts SET needs_scrape = 0, next_scrape_at = NULL, last_scrape_at = ?, "
            "last_scrape_error = ? WHERE uri = ?", (now, why, uri))
        self.failed += 1
        if why not in ("not_found", "deleted_before_scrape") and why not in FINAL_LABELS.values():
            log(f"gave up scraping {uri} ({why}); `watch --retry-failed` will try again")

    async def aclose(self) -> None:
        await self.client.aclose()


# --------------------------------------------------------------------------- firehose watcher

class Watcher:
    def __init__(self, store: Store, endpoints: list[Endpoint], cache_us: int,
                 scraper: Scraper | None, since_us: int | None, quiet: bool):
        self.store = store
        self.endpoints = endpoints
        self.cache_us = cache_us
        self.scraper = scraper
        self.first_cursor_us = since_us      # --since: used for the first connection only
        self.quiet = quiet
        self.stopping = False
        self.stream_task: asyncio.Task | None = None
        self.ws = None
        # Recently created posts, uri -> (seen_us, cid, text), oldest first: the previous
        # version of an edit is usually right here.
        self.recent: dict[str, tuple] = {}
        self.arrivals: collections.deque = collections.deque()   # (seen_us, uri)
        self.n_events = self.n_creates = self.n_updates = self.n_deletes = 0
        self.n_edits = self.n_dups = self.n_bad = self.n_binary = 0
        self.s_events = self.s_edits = 0     # counters as of the last status line
        self.last_seq: int | None = None     # highest seq seen this run (None on v1 endpoints)
        self.seq_host: str | None = None     # host that assigned last_seq
        self.last_time_us: int | None = None # newest event time; portable across hosts
        self.stream_now_us = 0               # event-time clock used to age out remembered posts
        self.gap_start_us: int | None = None
        self.rejections = 0                  # consecutive cursors refused
        self.last_msg = time.monotonic()
        self.last_commit = time.monotonic()
        self.last_status = time.monotonic()
        # position saved by the previous run
        self.saved_seq = store.get_meta("last_seq")
        self.saved_host = store.get_meta("cursor_host")
        saved_time = store.get_meta("last_time_us")
        if saved_time:
            self.last_time_us = int(saved_time)

    # -- lifecycle ---------------------------------------------------------

    def request_stop(self) -> None:
        self.stopping = True
        if self.stream_task:
            self.stream_task.cancel()

    def _on_signal(self, signum: int) -> None:
        if self.stopping:  # second Ctrl-C: exit immediately
            signal.signal(signum, signal.SIG_DFL)
            os.kill(os.getpid(), signum)
        self.request_stop()

    async def run(self, duration: float | None) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self._on_signal, sig)
            except (NotImplementedError, RuntimeError):
                pass
        # Everything written from here on joins this transaction until commit().
        self.store.conn.execute("BEGIN")
        tasks = [asyncio.create_task(self.stream()), asyncio.create_task(self.maintenance())]
        if self.scraper:
            tasks.append(asyncio.create_task(self.scraper.run()))
        error: BaseException | None = None
        try:
            done, _ = await asyncio.wait(tasks, timeout=duration, return_when=asyncio.FIRST_COMPLETED)
            if duration is not None and not done:
                self.request_stop()
            else:
                for task in done:
                    if not task.cancelled() and task.exception() is not None:
                        error = task.exception()
        finally:
            self.stopping = True
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            self.finish()
            if self.scraper:
                await self.scraper.aclose()
        if error is not None:
            raise error

    async def maintenance(self) -> None:
        """Housekeeping once a second: forget old posts, commit, report, watch for a stall."""
        while not self.stopping:
            woke = time.monotonic()
            await asyncio.sleep(1.0)
            if DEBUG and time.monotonic() - woke > 1.25:  # the event loop could not run
                log(f"event loop stalled for {time.monotonic() - woke - 1.0:.1f}s")
            self.prune()
            self.status()
            if time.monotonic() - self.last_commit >= COMMIT_SECONDS:
                await self.commit()
            if self.ws is not None and time.monotonic() - self.last_msg > IDLE_TIMEOUT:
                self.log(f"no data for {IDLE_TIMEOUT}s; reconnecting")
                await self.ws.close()

    def save_cursor(self) -> None:
        self.store.set_meta({
            "last_seq": self.last_seq,
            "cursor_host": self.seq_host if self.last_seq is not None else None,
            "last_time_us": self.last_time_us})

    async def commit(self) -> None:
        """Write the batch out with the cursor, so the saved position always matches the
        data exactly, then open the next one."""
        conn = self.store.conn
        self.save_cursor()
        if conn.in_transaction:
            conn.execute("COMMIT")
        self.last_commit = time.monotonic()
        await asyncio.sleep(TX_GAP)  # leaves the database free for another process to write
        if not conn.in_transaction:
            conn.execute("BEGIN")

    def finish(self) -> None:
        self.save_cursor()
        if self.store.conn.in_transaction:
            self.store.conn.execute("COMMIT")

    def prune(self) -> None:
        """Forget posts older than the cache TTL, judged on the stream's own clock so that
        replaying old events does not pile them up, and never keep more than REMEMBER_MAX."""
        if not self.cache_us or not self.stream_now_us:
            return
        cutoff = self.stream_now_us - self.cache_us
        while self.arrivals and (self.arrivals[0][0] < cutoff or len(self.recent) > REMEMBER_MAX):
            seen_us, uri = self.arrivals.popleft()
            known = self.recent.get(uri)
            if known is not None and known[0] == seen_us:  # superseded entries wait their turn
                del self.recent[uri]

    def status(self) -> None:
        now = time.monotonic()
        if self.quiet or now - self.last_status < 60:
            return
        dt = now - self.last_status
        self.last_status = now
        scrapes = "scrape off"
        if self.scraper:
            reasons = ", ".join(f"{why} {n}" for why, n in self.scraper.reasons.most_common(3))
            scrapes = (f"scraped ok {self.scraper.ok:,}, pending {self.scraper.pending()}, "
                       f"retries {self.scraper.retries:,}" + (f" ({reasons})" if reasons else "")
                       + f", gave up {self.scraper.failed:,}")
        self.log(f"{(self.n_events - self.s_events) / dt:,.0f} events/s | "
                 f"edits +{self.n_edits - self.s_edits} ({self.n_edits:,} total) | {scrapes} | "
                 f"remembered {len(self.recent):,}")
        self.s_events, self.s_edits = self.n_events, self.n_edits

    def log(self, msg: str) -> None:
        if not self.quiet:
            log(msg)

    # -- streaming ---------------------------------------------------------

    async def stream(self) -> None:
        self.stream_task = asyncio.current_task()
        idx, backoff = 0, 1.0
        while not self.stopping:
            ep = self.endpoints[idx % len(self.endpoints)]
            cursor, kind = self.resume_cursor(ep)
            time_cursor = cursor if kind == "time" else None
            url = ep.url(cursor)
            connected = False
            try:
                self.ws = ws = await open_stream(url)
                connected = True
                self.rejections = 0
                self.first_cursor_us = None
                if ep.v1 or self.seq_host != ep.host:  # seqs are per instance
                    self.last_seq, self.seq_host = None, None if ep.v1 else ep.host
                where = "live tip" if cursor is None else (
                    f"seq cursor {cursor}" if kind == "seq" else f"time cursor {fmt_time(us_to_iso(cursor))}")
                self.log(f"connected to {ep} ({where})")
                try:
                    await self.session(ws, ep, time_cursor)
                finally:
                    self.ws = None
                    await ws.close()
                backoff = 1.0  # closed by the server: reconnect promptly, same host
            except CursorRejected as exc:
                self.on_cursor_rejected(ep, exc, kind)
                idx += 1  # the next attempt resumes by time, on the next instance
                await asyncio.sleep(1.0)
                continue
            except BadRequest as exc:
                raise SystemExit(f"Jetstream rejected the request: {exc}\nURL: {url}") from exc
            except (WebSocketException, OSError, asyncio.TimeoutError) as exc:
                self.log(f"disconnected from {ep}: {exc}")
            if self.stopping:
                break
            if not connected:  # could not dial: try the next endpoint
                idx += 1
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60.0)

    def resume_cursor(self, ep: Endpoint) -> tuple[int | None, str | None]:
        """Where to resume: this run's seq on the same host, else the position saved by the
        previous run on the same host, else the last event time, else the live tip."""
        if self.first_cursor_us is not None:
            return self.first_cursor_us, "time"
        if not ep.v1:
            if self.last_seq is not None and self.seq_host == ep.host:
                return self.last_seq, "seq"
            if self.last_seq is None and self.saved_host == ep.host and self.saved_seq:
                return int(self.saved_seq), "seq"
        time_us = self.last_time_us
        return (time_us - REWIND_US, "time") if time_us else (None, None)

    def on_cursor_rejected(self, ep: Endpoint, exc: Exception, kind: str | None) -> None:
        """The instance no longer holds events as old as our cursor. Seqs are instance-local,
        so the next attempt (on the next instance) resumes by time instead: a time cursor is
        clamped to what the instance still retains rather than rejected. Only when every
        instance has refused is the gap accepted."""
        message = str(exc)
        try:
            message = json.loads(message).get("message", message)
        except ValueError:
            pass
        self.log(f"{ep} rejected the {kind or ''} cursor: {message}")
        self.last_seq = self.saved_seq = None
        if kind == "seq":  # says nothing about what the instance still holds by time: try that
            return
        self.rejections += 1
        if self.rejections < len(self.endpoints):
            return
        start = self.last_time_us or self.first_cursor_us
        log(f"WARNING: no endpoint still holds events going back to "
            f"{fmt_time(us_to_iso(start)) if start else 'the saved cursor'}; resuming from the "
            f"live tip. Edits in that gap were not captured.")
        if start:
            self.store.conn.execute("INSERT OR IGNORE INTO gaps VALUES (?, ?, ?, ?)",
                                    (start, now_us(), ep.host, message))
        self.first_cursor_us = self.last_time_us = None
        self.rejections = 0

    async def session(self, ws, ep: Endpoint, time_cursor: int | None) -> None:
        while not self.stopping:
            raw = await ws.recv()
            self.last_msg = time.monotonic()
            self.handle(ep, raw, time_cursor)

    def handle(self, ep: Endpoint, raw: Any, time_cursor: int | None) -> None:
        if isinstance(raw, bytes):
            self.n_binary += 1
            return
        try:
            ev = json.loads(raw)
        except ValueError:
            self.n_bad += 1
            return
        if not isinstance(ev, dict):
            self.n_bad += 1
            return
        if "payload" in ev:  # v2
            p = ev["payload"]
            kind = p.get("$type") if isinstance(p, dict) else None
            if kind == V2_COMMIT:
                time_us = iso_to_us(p.get("witnessedAt")) or iso_to_us(p.get("time"))
                self.on_commit(ep.host, p.get("seq"), p.get("did"), time_us, p.get("time"),
                               p.get("rev"), p.get("operation"), p.get("collection"), p.get("rkey"),
                               p.get("record"), p.get("cid"))
            elif kind == V2_INFO:
                self.log(f"Jetstream notice: {p.get('name')}: {p.get('message')}")
                if p.get("name") == "OutdatedCursor" and time_cursor:
                    self.gap_start_us = time_cursor
            else:
                self.n_bad += 1
        elif ev.get("$type") == "error":
            log(f"Jetstream error frame: {ev.get('error')}: {ev.get('message')}")
            if ev.get("error") == "CursorTooOld":
                raise CursorRejected(ev.get("message"))
        elif ev.get("kind") == "commit":  # legacy v1
            c = ev.get("commit") or {}
            time_us = ev.get("time_us")
            self.on_commit(ep.host, None, ev.get("did"), time_us,
                           us_to_iso(time_us) if isinstance(time_us, int) else None,
                           c.get("rev"), c.get("operation"), c.get("collection"), c.get("rkey"),
                           c.get("record"), c.get("cid"))
        elif "kind" not in ev:  # v1 lets identity/account events through its collection filter
            self.n_bad += 1

    def on_commit(self, host: str, seq: Any, did: Any, time_us: Any, time_iso: Any, rev: Any,
                  op: Any, collection: Any, rkey: Any, record: Any, cid: Any) -> None:
        if collection != POST or op not in ("create", "update", "delete") \
                or not isinstance(did, str) or not isinstance(rkey, str) \
                or (op != "delete" and not isinstance(record, dict)):
            self.n_bad += 1
            return
        if isinstance(time_us, int):
            if self.last_time_us is None or time_us > self.last_time_us:
                self.last_time_us = time_us
            if time_us > self.stream_now_us:
                self.stream_now_us = time_us
        else:
            time_us = now_us()
        if isinstance(seq, int) and self.seq_host and (self.last_seq is None or seq > self.last_seq):
            self.last_seq = seq
        self.n_events += 1
        if self.gap_start_us is not None:  # first event after a clamped cursor
            self.store.conn.execute("INSERT OR IGNORE INTO gaps VALUES (?, ?, ?, ?)",
                                    (self.gap_start_us, time_us, host, "OutdatedCursor"))
            self.gap_start_us = None
        if op == "create":
            self.n_creates += 1
            if self.cache_us:
                uri = f"at://{did}/{POST}/{rkey}"
                text = record.get("text")
                self.recent[uri] = (time_us, cid, text if isinstance(text, str) else None)
                self.arrivals.append((time_us, uri))
        elif op == "update":
            self.n_updates += 1
            self.on_update(host, seq, did, time_us, time_iso, rev, rkey, record, cid)
        else:
            self.n_deletes += 1
            uri = f"at://{did}/{POST}/{rkey}"
            self.recent.pop(uri, None)
            # The AppView drops a deleted post at once, so a pending scrape can never succeed.
            self.store.conn.execute("""
                UPDATE posts SET deleted_us = ?, deleted_at = ?,
                    needs_scrape = CASE WHEN needs_scrape = 1 THEN 0 ELSE needs_scrape END,
                    next_scrape_at = NULL,
                    last_scrape_error = CASE WHEN needs_scrape = 1 THEN 'deleted_before_scrape'
                                             ELSE last_scrape_error END
                WHERE uri = ? AND edit_count > 0 AND deleted_us IS NULL""", (time_us, time_iso, uri))

    def on_update(self, host: str, seq: Any, did: str, time_us: int, time_iso: Any, rev: Any,
                  rkey: str, record: dict, cid: Any) -> None:
        uri = f"at://{did}/{POST}/{rkey}"
        text = record.get("text") if isinstance(record.get("text"), str) else None
        created_at = record.get("createdAt")
        created_us = iso_to_us(created_at)
        reply = record.get("reply") if isinstance(record.get("reply"), dict) else {}
        embed = record.get("embed") if isinstance(record.get("embed"), dict) else {}

        # Previous version: from memory if the post was created (or last edited) recently,
        # else from its row if that row is not already newer than this edit, which happens
        # when history is replayed into a database that holds later state.
        prev_cid = prev_text = None
        known = self.recent.pop(uri, None)
        if known is not None:
            prev_cid, prev_text = known[1], known[2]
        else:
            hit = self.store.conn.execute(
                "SELECT current_cid, current_text FROM posts WHERE uri = ? AND last_seen_us <= ?",
                (uri, time_us)).fetchone()
            if hit:
                prev_cid, prev_text = hit[0], hit[1]

        cur = self.store.conn.execute(INSERT_EDIT, {
            "did": did, "rev": rev or seq, "rkey": rkey, "uri": uri, "seq": seq, "host": host,
            "time": time_iso or us_to_iso(time_us), "t": time_us, "cid": cid, "created_at": created_at,
            "delay": time_us - created_us if created_us is not None else None,
            "text": text or "", "prev_cid": prev_cid, "prev_text": prev_text,
            "record": json.dumps(record, ensure_ascii=False, separators=(",", ":")),
            "root": (reply.get("root") or {}).get("uri"), "embed": embed.get("$type"),
            "captured": us_to_iso(now_us())})
        inc = 1 if cur.rowcount == 1 else 0  # 0: this op was already delivered and stored
        if inc:
            self.n_edits += 1
            if self.scraper:
                self.scraper.wake(uri, SCRAPE_DELAY)
        else:
            self.n_dups += 1
        self.store.conn.execute(UPSERT_EDITED, {
            "uri": uri, "did": did, "rkey": rkey, "created_at": created_at, "created_us": created_us,
            "t": time_us, "cid": cid, "text": text, "inc": inc})


# --------------------------------------------------------------------------- commands

def is_watcher_process(pid: int) -> bool:
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as f:
            return os.path.basename(__file__).encode() in f.read()
    except OSError:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        return True


def acquire_lock(store: Store) -> None:
    """Refuse to run two watchers on one database: they would fight over the saved cursor."""
    pid = store.get_meta("watcher_pid")
    holder = store.get_meta("watcher_db")
    try:
        pid = int(pid) if pid else None
    except ValueError:
        pid = None
    # A lock without a path was written by version 1.0; one for another path came along
    # with a copy of the database file and says nothing about this one.
    if pid and holder in (None, store.path) and is_watcher_process(pid):
        sys.exit(f"another watcher (pid {pid}) seems to be using {store.path}; "
                 f"stop it first or pass --db elsewhere")
    store.set_meta({"watcher_pid": os.getpid(), "watcher_db": store.path})


def repair(store: Store) -> None:
    """Bring a database written by an earlier version up to date. Version 1.0 filed every
    created post into the posts table; that was only a cache, and is dropped here. It also
    skipped the edit counter for edits older than what it already knew, so counts are rebuilt
    and any edit that never got queued for scraping is queued."""
    conn = store.conn
    leftover = conn.execute("SELECT COUNT(*) FROM posts WHERE edit_count = 0").fetchone()[0]
    if leftover:
        log(f"dropping {leftover:,} cached posts left behind by version 1.0 (one-time cleanup)")
        conn.execute("DELETE FROM posts WHERE edit_count = 0 AND uri NOT IN (SELECT uri FROM edits)")
    fixed = conn.execute("""
        UPDATE posts SET edit_count = (SELECT COUNT(*) FROM edits e WHERE e.uri = posts.uri)
        WHERE edit_count <> (SELECT COUNT(*) FROM edits e WHERE e.uri = posts.uri)""").rowcount
    queued = conn.execute("""
        UPDATE posts SET needs_scrape = 1, scrape_attempts = 0, next_scrape_at = NULL
        WHERE edit_count > 0 AND needs_scrape = 0 AND last_scrape_error IS NULL
          AND NOT EXISTS (SELECT 1 FROM versions v WHERE v.uri = posts.uri
                          AND v.cid = posts.current_cid)""").rowcount
    if fixed or queued:
        log(f"repaired {fixed:,} edit counts; queued {queued:,} histories that were never scraped")
    if leftover:
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")


async def run_watch(watcher: Watcher, retry_failed: bool) -> None:
    if watcher.scraper:
        pending = watcher.scraper.reschedule_pending(retry_failed)
        if pending:
            log(f"{pending:,} recorded edits still need their history scraped; resuming those")
    await watcher.run(watcher.duration)


def cmd_watch(args: argparse.Namespace) -> int:
    need_deps()
    since_us = parse_since(args.since) if args.since else None
    if args.since and since_us is None:
        sys.exit(f"--since: cannot parse {args.since!r} (try '30m', '6h', '2d' or a timestamp)")
    if args.duration is not None and args.duration <= 0:
        sys.exit("--duration must be positive")
    try:
        endpoints = [Endpoint(u) for u in (args.urls or DEFAULT_URLS)]
    except ValueError as exc:
        sys.exit(str(exc))

    store = Store(args.db)
    acquire_lock(store)
    repair(store)
    scraper = None if args.no_scrape else Scraper(store, args.scrape_rate)
    watcher = Watcher(store, endpoints, int(args.post_cache_hours * HOUR), scraper, since_us, args.quiet)
    watcher.duration = args.duration
    try:
        saved = (f"seq {watcher.saved_seq} on {watcher.saved_host}" if watcher.saved_seq
                 else f"last event {fmt_time(us_to_iso(watcher.last_time_us))} UTC"
                 if watcher.last_time_us else "nothing yet (starting at the live tip)")
        log(f"database {store.path} | resuming from {saved}")
        log(f"endpoints {', '.join(map(str, endpoints))} | remembering new posts for "
            f"{args.post_cache_hours:g}h | "
            f"scraping {'off' if not scraper else f'at up to {args.scrape_rate:g} req/s'} | "
            f"Ctrl-C stops it cleanly")
        asyncio.run(run_watch(watcher, args.retry_failed))
    except KeyboardInterrupt:
        pass
    finally:
        store.set_meta({"watcher_pid": None})
    odd = (f" [{watcher.n_dups:,} redelivered, {watcher.n_bad:,} unparseable, "
           f"{watcher.n_binary:,} binary frames]" if watcher.n_dups or watcher.n_bad or watcher.n_binary else "")
    log(f"stopped: {watcher.n_events:,} events, {watcher.n_edits:,} edits recorded"
        + (f", {scraper.ok:,} histories scraped" if scraper else "") + odd)
    return 0


def cmd_stats(args: argparse.Namespace) -> int:
    store = Store(args.db, create=False)
    conn = store.conn.execute

    def one(sql: str, *params: Any) -> int:
        return conn(sql, params).fetchone()[0]

    edits = one("SELECT COUNT(*) FROM edits")
    edited_posts = one("SELECT COUNT(*) FROM posts WHERE edit_count > 0")
    versions = one("SELECT COUNT(*) FROM versions")
    pending = one("SELECT COUNT(*) FROM posts WHERE needs_scrape = 1")
    first, last = conn("SELECT MIN(time), MAX(time) FROM edits").fetchone()
    out = [f"database    {store.path} ({store.size_bytes() / 1e6:.1f} MB)"]
    if edits:
        out.append(f"edits       {edits:,} recorded, {fmt_time(first)} to {fmt_time(last)} UTC")
        out.append(f"            {one('SELECT COUNT(*) FROM edits WHERE time_us > ?', now_us() - 86400 * 1_000_000):,}"
                   f" in the last 24h; "
                   f"{one('SELECT COUNT(*) FROM (SELECT uri FROM edits GROUP BY uri HAVING COUNT(*) > 1)'):,}"
                   " posts edited more than once")
        delays = sorted(d for (d,) in conn(
            "SELECT edit_delay_us FROM edits WHERE edit_delay_us >= 0"))
        if delays:
            def pct(q: float) -> int:
                return delays[min(len(delays) - 1, int(q * len(delays)))]
            out.append(f"edit delay  p50 {fmt_dur(pct(.5))}, p90 {fmt_dur(pct(.9))}, "
                       f"p99 {fmt_dur(pct(.99))}, max {fmt_dur(delays[-1])} (edit after posting)")
    else:
        out.append("edits       none recorded")
    deleted = one("SELECT COUNT(*) FROM posts WHERE edit_count > 0 AND deleted_us IS NOT NULL")
    out.append(f"posts       {edited_posts:,} edited posts"
               + (f", {deleted:,} of them deleted since" if deleted else ""))
    if versions:
        out.append(f"versions    {versions:,} scraped from the AppView"
                   + (f" ({versions / edited_posts:.2f} per edited post)" if edited_posts else ""))
    if pending:
        out.append(f"scrape      {pending:,} histories still pending")
    errors = conn("SELECT last_scrape_error, COUNT(*) FROM posts WHERE needs_scrape = 0 "
                  "AND last_scrape_error IS NOT NULL GROUP BY 1 ORDER BY 2 DESC").fetchall()
    if errors:
        out.append("scrapes     not completed: " + ", ".join(f"{n:,} {why}" for why, n in errors))
        if any(why in FINAL_LABELS.values() for why, _ in errors):
            out.append("            the AppView lists only the edits it accepted (text changed, embed "
                       "untouched);\n            the others are kept from the firehose alone, with the "
                       "last accepted version as their 'before'")
    seq, host, time_us = (store.get_meta(k) for k in ("last_seq", "cursor_host", "last_time_us"))
    if seq or time_us:
        out.append("firehose    cursor " + (f"seq {seq} on {host}" if seq
                                               else f"last event {fmt_time(us_to_iso(int(time_us)))} UTC"))
    gaps = conn("SELECT COUNT(*), MIN(start_us), MAX(end_us) FROM gaps").fetchone()
    if gaps[0]:
        out.append(f"gaps        {gaps[0]:,} period(s) not captured, between "
                   f"{fmt_time(us_to_iso(gaps[1]))} and {fmt_time(us_to_iso(gaps[2]))} UTC")
    print("\n".join(out))
    return 0


def cmd_show(args: argparse.Namespace) -> int:
    rows = Store(args.db, create=False).conn.execute(
        "SELECT * FROM edit_history" + (" WHERE " + " AND ".join(args.where) if args.where else "")
        + " ORDER BY edit_time_us DESC, uri LIMIT ?", (*args.params, args.limit)).fetchall()

    if args.json:
        for row in rows:
            item = {k: row[k] for k in row.keys()}
            for key in ("record_after", "after_view", "before_view"):
                item[key] = json.loads(item[key]) if item[key] else None
            print(json.dumps(item, ensure_ascii=False))
        return 0
    columns = [k for k in rows[0].keys()
               if k not in ("record_after", "after_view", "before_view")] if rows else []
    if args.csv:
        writer = csv.writer(sys.stdout)
        writer.writerow(columns)
        for row in rows:
            writer.writerow(row[k] for k in columns)
        return 0
    if not rows:
        print("no edits recorded")
        return 0
    if args.full:
        for row in rows:
            print(f"{fmt_time(row['edit_time'])}  {row['handle'] or row['did']}  "
                  f"version {row['version_no'] if row['version_no'] is not None else '?'}"
                  f"{'  [' + show_flags(row) + ']' if show_flags(row) else ''}")
            print(f"  {row['uri']}")
            if row["changed_fields"]:
                print(f"  changed: {row['changed_fields']}")
            print(f"  - {row['text_before']}")
            print(f"  + {row['text_after']}")
        return 0
    for row in rows:
        version = (f"{row['version_no']}/{row['edit_count']}" if row["version_no"] is not None
                   else f"?/{row['edit_count']}")
        flags = show_flags(row)
        print(f"{fmt_time(row['edit_time'])}  {pad(row['handle'] or row['did'], 26)} {version:>5}  "
              f"{clip(row['text_before'], 44)} → {clip(row['text_after'], 44)}{'  ' + flags if flags else ''}")
    print("\nD = deleted since   P = AppView history not scraped yet   "
          "! = scraping gave up (see stats)\n"
          "F = not in the AppView's history: the edit was not accepted (embed changed) or the "
          "post is gone; shown from the firehose alone")
    return 0


def add_show_filters(parser: argparse.ArgumentParser) -> None:
    """Row filters for `show`, turned into SQL in show_filters()."""
    parser.add_argument("--since", metavar="DURATION", help="only edits newer than this, e.g. 6h")
    parser.add_argument("--did", help="only posts by this DID")
    parser.add_argument("--handle", help="only posts whose author's handle contains this")
    parser.add_argument("--uri", help="only this post")
    parser.add_argument("--min-version", type=int, metavar="N",
                        help="only the Nth edit of a post or later")
    parser.add_argument("--text-changed", action="store_true",
                        help="only edits where the text actually differs")


def show_filters(args: argparse.Namespace) -> tuple[list[str], list[Any]]:
    where, params = [], []
    if args.since:
        since_us = parse_since(args.since)
        if since_us is None:
            sys.exit(f"--since: cannot parse {args.since!r} (try '6h' or a timestamp)")
        where.append("edit_time_us >= ?")
        params.append(since_us)
    for clause, value in (("uri = ?", args.uri), ("did = ?", args.did),
                          ("handle LIKE ?", f"%{args.handle}%" if args.handle else None),
                          ("version_no >= ?", args.min_version)):
        if value is not None:
            where.append(clause)
            params.append(value)
    if args.text_changed:
        where.append("text_before IS NOT NULL AND text_after IS NOT NULL AND text_before <> text_after")
    return where, params


async def to_post_uri(client: "httpx.AsyncClient", arg: str) -> str:
    """Accept at:// URIs and https://bsky.app/profile/<handle>/post/<rkey> URLs."""
    arg = arg.strip()
    if arg.startswith("at://"):
        return arg
    m = re.match(r"https?://(?:www\.)?bsky\.app/profile/([^/]+)/post/([A-Za-z0-9]+)/?", arg)
    if not m:
        raise ValueError(f"not a post URI or bsky.app post URL: {arg!r}")
    profile, rkey = m.groups()
    did = profile if profile.startswith("did:") else None
    if did is None:
        r = await client.get("/xrpc/com.atproto.identity.resolveHandle", params={"handle": profile})
        if r.status_code != 200:
            raise ValueError(f"could not resolve handle {profile!r}: {r.text[:200]}")
        did = r.json().get("did")
    return f"at://{did}/{POST}/{rkey}"


async def scrape_uris(args: argparse.Namespace) -> None:
    store = None if args.no_save else Store(args.db)
    scraper = Scraper(store, rate=0)
    try:
        args_ = [u for u in args.uri if u != "-"]
        if "-" in args.uri:  # read URIs from stdin
            args_ += [line.strip() for line in sys.stdin if line.strip()]
        for arg in args_:
            try:
                uri = await to_post_uri(scraper.client, arg)
            except ValueError as exc:
                print(str(exc), file=sys.stderr)
                continue
            kind, info = await scraper.fetch(uri)
            if kind != "ok":
                print(f"{uri}: {kind}: {info}", file=sys.stderr)
                continue
            versions = info["versions"]
            if store:
                store.conn.execute("BEGIN")
                store.conn.executemany(
                    PUT_VERSION, version_rows(uri, uri.split("/")[2], versions, us_to_iso(now_us())))
                store.conn.execute("COMMIT")
            print(f"{uri}  ({len(versions)} version{'s' if len(versions) != 1 else ''})")
            for i, v in enumerate(versions):
                label = "original" if i == len(versions) - 1 else f"edit {len(versions) - 1 - i}"
                print(f"  {fmt_time(v.get('editedAt') or v.get('indexedAt'))}  {label:<8} "
                      f"@{(v.get('author') or {}).get('handle')}  "
                      f"{clip((v.get('record') or {}).get('text'), 200)}")
    finally:
        await scraper.aclose()


def cmd_scrape(args: argparse.Namespace) -> int:
    need_deps()
    asyncio.run(scrape_uris(args))
    return 0


# --------------------------------------------------------------------------- CLI

COMMANDS = ("watch", "stats", "show", "scrape")


def build_parser() -> argparse.ArgumentParser:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--db", default=DEFAULT_DB,
                        help=f"SQLite file (default: $BSKY_EDITS_DB or {DEFAULT_DB})")
    parser = argparse.ArgumentParser(
        prog="bsky_edit_history.py",
        description="Watch the Bluesky firehose and scrape every post that gets edited.",
        epilog="Run as `uv run bsky_edit_history.py <command>`. With no command, `watch` is assumed.")
    sub = parser.add_subparsers(dest="command", required=True)

    w = sub.add_parser("watch", parents=[common],
                       description="Tail the firehose and record post edits.",
                       help="tail the firehose and record post edits (default)")
    w.add_argument("--url", action="append", dest="urls", metavar="WS_URL",
                   help="Jetstream endpoint to read (repeatable for failover); default: Bluesky's "
                        "two v2 instances. Legacy v1 /subscribe URLs also work.")
    w.add_argument("--since", metavar="DURATION",
                   help="replay from this long ago before going live, e.g. 30m, 6h (Jetstream keeps "
                        "roughly the last 37 hours); overrides the saved position for this run")
    w.add_argument("--post-cache-hours", type=float, default=DEFAULT_CACHE_HOURS, metavar="HOURS",
                   help="how long to remember newly created posts (in memory, about 0.6 kB each), "
                        "so the previous text of an edit is known from the firehose alone; "
                        f"0 disables (default: {DEFAULT_CACHE_HOURS:g})")
    w.add_argument("--no-scrape", action="store_true",
                   help="never call the AppView; the history is then limited to what the firehose "
                        "itself showed (edits to posts older than the cache have no 'before')")
    w.add_argument("--scrape-rate", type=float, default=4.0, metavar="REQ_PER_SEC",
                   help="max AppView requests per second (default: 4)")
    w.add_argument("--retry-failed", action="store_true",
                   help="retry edits whose history could not be scraped because of network or "
                        "AppView errors (edits the AppView did not accept stay unlisted)")
    w.add_argument("--duration", type=float, metavar="SECONDS",
                   help="stop cleanly after this many seconds")
    w.add_argument("--quiet", action="store_true",
                   help="no progress lines (warnings and errors still print)")
    w.set_defaults(func=cmd_watch)

    s = sub.add_parser("stats", parents=[common], description="Summarize what has been collected.",
                       help="summary of what has been collected")
    s.set_defaults(func=cmd_stats)

    sh = sub.add_parser("show", parents=[common], description="List recorded edits, newest first.",
                        help="list recorded edits with before/after text")
    add_show_filters(sh)
    sh.add_argument("--limit", type=int, default=30, help="rows to return (default: 30)")
    sh.add_argument("--full", action="store_true", help="full before/after text and post links")
    sh.add_argument("--json", action="store_true",
                    help="one JSON object per row, including the full records")
    sh.add_argument("--csv", action="store_true", help="CSV")
    sh.set_defaults(func=cmd_show)

    sc = sub.add_parser("scrape", parents=[common],
                        description="Fetch and store the version history of specific posts.",
                        help="fetch the version history of specific posts")
    sc.add_argument("--uri", action="append", required=True,
                    help="at:// post URI or https://bsky.app/profile/<handle>/post/<rkey> URL "
                         "(repeatable; '-' reads URIs from stdin)")
    sc.add_argument("--no-save", action="store_true", help="print without writing to the database")
    sc.set_defaults(func=cmd_scrape)
    return parser


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    if not argv or argv[0] not in COMMANDS:
        if argv and argv[0] in ("-h", "--help"):
            build_parser().print_help()
            return 0
        argv = ["watch"] + argv
    args = build_parser().parse_args(argv)
    if args.command == "show":
        args.where, args.params = show_filters(args)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
