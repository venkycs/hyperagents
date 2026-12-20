# Durable rows in RelataDB, written by one ordered writer.
#
# The board service is the only writer of the team's coordination state. It keeps that state in memory and
# records every change here: changes are committed in the order they were made, up to 64 to an atomic
# bundle, so after a crash the database holds the state as it was after some change, never a mixture. One
# writer with full bundles is also the fastest way to write: a commit costs an fsync whatever its size, and
# concurrent commits slow each other down.

from __future__ import annotations

import asyncio
import hashlib
import http.client
import json
import time
import urllib.parse
import uuid
from collections import deque
from typing import Any, Callable, Deque, Dict, Iterator, List, Optional, Set, Tuple

# RelataDB's limits for POST /v1/commit are 64 operations and a body of 1 MiB.
MAX_OPERATIONS = 64
MAX_BUNDLE_BYTES = 900_000
# A longer text field is stored in pieces: a character takes at most 6 bytes of JSON, so that a row with
# several fields of this length still fits in a bundle.
CHUNK_CHARS = 40_000
BLOB_TABLE = "AgenshBlob"
PAGE_ROWS = 1000
# How long a commit is retried, under one idempotency key, before the service gives up and is restarted.
COMMIT_DEADLINE_SECONDS = 120.0
_RETRY_STATUS = (408, 425, 429, 500, 502, 503, 504)

Key = Tuple[str, str]


class RelataError(RuntimeError):
    def __init__(self, status: int, code: str, detail: str) -> None:
        super().__init__(f"RelataDB answered {status} {code}: {detail}")
        self.status = status
        self.code = code


class RelataClient:
    """A blocking client of the few routes the service uses. Each call has a connection of its own."""

    def __init__(self, url: str, token: str, timeout: float = 60.0) -> None:
        parts = urllib.parse.urlsplit(url)
        if parts.scheme not in ("http", "https") or not parts.hostname:
            raise ValueError("RELATA_URL must be an http(s) URL")
        self._https = parts.scheme == "https"
        self._host, self._port = parts.hostname, parts.port
        self._prefix = parts.path.rstrip("/")
        self._token = token
        self._timeout = timeout

    def request(self, method: str, path: str, body: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        kind = http.client.HTTPSConnection if self._https else http.client.HTTPConnection
        connection = kind(self._host, self._port, timeout=self._timeout)
        headers = {"Content-Type": "application/json"}
        if self._token:
            headers["Authorization"] = f"Bearer {self._token}"
        try:
            data = None if body is None else json.dumps(body, ensure_ascii=False).encode()
            connection.request(method, self._prefix + path, data, headers)
            response = connection.getresponse()
            raw = response.read()
        finally:
            connection.close()
        try:
            answer = json.loads(raw) if raw else {}
        except ValueError:
            answer = {}
        if not isinstance(answer, dict):
            answer = {"data": answer}
        if response.status >= 300:
            raise RelataError(response.status, str(answer.get("code") or "unknown"),
                              str(answer.get("detail") or raw[:300].decode(errors="replace")))
        return answer

    def query(self, sql: str, params: Optional[List[Any]] = None) -> List[Dict[str, Any]]:
        body: Dict[str, Any] = {"sql": sql}
        if params:
            body["params"] = params
        return list(self.request("POST", "/v1/query", body).get("data") or [])

    def ready(self) -> bool:
        try:
            self.request("GET", "/health/ready")
            return True
        except (OSError, http.client.HTTPException, RelataError):
            return False

    def commit(self, operations: List[Dict[str, Any]], deadline: float = COMMIT_DEADLINE_SECONDS) -> None:
        """Commit a bundle once. A lost or uncertain answer is retried under the same key, which RelataDB
        answers with the first outcome when the bundle had landed."""
        body = {"idempotencyKey": f"agensh-{uuid.uuid4()}", "operations": operations}
        until = time.monotonic() + deadline
        delay = 0.1
        while True:
            try:
                self.request("POST", "/v1/commit", body)
                return
            except RelataError as error:
                if error.status not in _RETRY_STATUS or time.monotonic() + delay > until:
                    raise
            except (OSError, http.client.HTTPException):
                if time.monotonic() + delay > until:
                    raise
            time.sleep(delay)
            delay = min(delay * 2, 5.0)


class _Change:
    __slots__ = ("key", "row", "size")

    def __init__(self, key: Key, row: Optional[Dict[str, Any]]) -> None:
        self.key = key
        self.row = row
        self.size = 200 + (len(json.dumps(row, ensure_ascii=False).encode()) if row is not None else 0)


class RelataStore:
    """put() and delete() queue a change; flush() returns once every change queued before it is durable.

    The caller changes its own memory and calls put() in one step of the event loop, then awaits flush()
    before it answers. A commit that cannot be made leaves memory ahead of the database: on_fatal is then
    called, and must end the process, whose next start reads the state the database has.
    """

    def __init__(self, client: RelataClient, on_fatal: Callable[[BaseException], None]) -> None:
        self.client = client
        self._on_fatal = on_fatal
        self._queue: Deque[_Change] = deque()
        self._stored: Set[Key] = set()
        self._queued_blobs: Set[str] = set()
        self._made = 0
        self._durable = 0
        self._waiters: Deque[Tuple[int, asyncio.Future]] = deque()
        self._wake = asyncio.Event()
        self._task: Optional[asyncio.Task] = None
        self._failure: Optional[BaseException] = None

    # ---- reading, at startup ----

    def load(self, table: str) -> Iterator[Tuple[str, Dict[str, Any]]]:
        """Every row of a table as (key, row), in key order. Blocking: for startup, before the writer runs."""
        last = ""
        while True:
            try:
                rows = self.client.query(f"SELECT * FROM {table} WHERE id > $1 ORDER BY id LIMIT {PAGE_ROWS}", [last])
            except RelataError as error:
                if not last and is_unknown_table(error):
                    return
                raise
            for row in rows:
                key = str(row["id"])
                self._stored.add((table, key))
                yield key, self._unpack(row)
            if len(rows) < PAGE_ROWS:
                return
            last = str(rows[-1]["id"])

    def _unpack(self, row: Dict[str, Any]) -> Dict[str, Any]:
        blobs = row.get("blobs")
        out = {name: value for name, value in row.items()
               if value is not None and name not in ("id", "blobs", "created_by") and not name.startswith("_")}
        for name, (digest, count) in (json.loads(blobs) if blobs else {}).items():
            keys = [f"{digest}-{index}" for index in range(count)]
            parts = {str(part["id"]): str(part["piece"]) for at in range(0, count, 100) for part in
                     self.client.query(f"SELECT id, piece FROM {BLOB_TABLE} WHERE id IN ($1)", [keys[at:at + 100]])}
            if len(parts) != count:
                raise RuntimeError(f"RelataDB holds {len(parts)} of the {count} pieces of {digest}")
            self._stored.update((BLOB_TABLE, key) for key in keys)
            out[name] = "".join(parts[key] for key in keys)
        return out

    # ---- writing ----

    def put(self, table: str, key: str, row: Dict[str, Any]) -> None:
        """Queue a row's new content: scalars, with None for a field it lacks."""
        stored: Dict[str, Any] = {}
        blobs: Dict[str, Tuple[str, int]] = {}
        for name, value in row.items():
            if value is None:
                continue
            if isinstance(value, str) and len(value) > CHUNK_CHARS:
                blobs[name] = self._put_blob(value)
            else:
                stored[name] = value
        if blobs:
            stored["blobs"] = json.dumps(blobs)
        self._push(_Change((table, key), stored))

    def delete(self, table: str, key: str) -> None:
        self._push(_Change((table, key), None))

    def _put_blob(self, text: str) -> Tuple[str, int]:
        # Named by content and queued ahead of its row: rewriting a row does not write its long text again.
        digest = hashlib.sha256(text.encode()).hexdigest()
        pieces = [text[at:at + CHUNK_CHARS] for at in range(0, len(text), CHUNK_CHARS)]
        last = (BLOB_TABLE, f"{digest}-{len(pieces) - 1}")
        if last not in self._stored and digest not in self._queued_blobs:
            self._queued_blobs.add(digest)
            for index, piece in enumerate(pieces):
                self._push(_Change((BLOB_TABLE, f"{digest}-{index}"), {"piece": piece}))
        return digest, len(pieces)

    def _push(self, change: _Change) -> None:
        if self._failure is not None:
            raise RuntimeError("the store has failed") from self._failure
        self._queue.append(change)
        self._made += 1
        self._wake.set()

    async def flush(self) -> None:
        if self._failure is not None:
            raise RuntimeError("the store has failed") from self._failure
        if self._durable >= self._made:
            return
        waiter = asyncio.get_running_loop().create_future()
        self._waiters.append((self._made, waiter))
        await waiter

    def start(self) -> None:
        self._task = asyncio.create_task(self._run())

    async def close(self) -> None:
        if self._task is None:
            return
        try:
            await self.flush()
        finally:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)

    def _take(self) -> Tuple[List[Dict[str, Any]], Dict[Key, Optional[Dict[str, Any]]], int]:
        """The next bundle: the longest run of queued changes that fits, each row as its last change left it.
        The bundle is atomic, so the versions in between are never to be seen."""
        rows: Dict[Key, Optional[Dict[str, Any]]] = {}
        sizes: Dict[Key, int] = {}
        total = taken = 0
        for change in self._queue:
            grown = total - sizes.get(change.key, 0) + change.size
            if taken and (grown > MAX_BUNDLE_BYTES or (change.key not in rows and len(rows) == MAX_OPERATIONS)):
                break
            rows[change.key], sizes[change.key], total = change.row, change.size, grown
            taken += 1
        for _ in range(taken):
            self._queue.popleft()
        operations = []
        for (table, key), row in rows.items():
            exists = (table, key) in self._stored
            if row is not None:
                operations.append({"op": "update" if exists else "create", "type": table, "id": key, "data": row})
            elif exists:
                operations.append({"op": "delete", "type": table, "id": key})
        return operations, rows, taken

    async def _run(self) -> None:
        try:
            while True:
                await self._wake.wait()
                self._wake.clear()
                while self._queue:
                    operations, rows, taken = self._take()
                    if operations:
                        await asyncio.to_thread(self.client.commit, operations)
                    for key, row in rows.items():
                        (self._stored.discard if row is None else self._stored.add)(key)
                        if key[0] == BLOB_TABLE:
                            self._queued_blobs.discard(key[1].rsplit("-", 1)[0])
                    self._durable += taken
                    while self._waiters and self._waiters[0][0] <= self._durable:
                        waiter = self._waiters.popleft()[1]
                        if not waiter.done():
                            waiter.set_result(None)
        except asyncio.CancelledError:
            raise
        except BaseException as error:
            self._failure = error
            for _, waiter in self._waiters:
                if not waiter.done():
                    waiter.set_exception(RuntimeError(f"the change could not be recorded: {error}"))
            self._waiters.clear()
            self._on_fatal(error)


def is_unknown_table(error: RelataError) -> bool:
    """Whether a query failed because nothing was ever written to its table."""
    return error.code == "REL_UNKNOWN_TYPE"
