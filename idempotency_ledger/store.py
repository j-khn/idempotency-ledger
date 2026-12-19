from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import Enum
import hashlib
import json
import math
from pathlib import Path
import secrets
import sqlite3
import time


class DecisionKind(str, Enum):
    NEW = "new"
    REPLAY = "replay"
    IN_PROGRESS = "in_progress"
    KEY_REUSED = "key_reused"


@dataclass(frozen=True)
class Lease:
    key: str
    fingerprint: str
    owner: str


@dataclass(frozen=True)
class StoredResponse:
    status: int
    headers: dict[str, str]
    body: bytes


@dataclass(frozen=True)
class Decision:
    kind: DecisionKind
    lease: Lease | None = None
    response: StoredResponse | None = None


class LostLease(RuntimeError):
    pass


def request_fingerprint(
    method: str,
    target: str,
    body: bytes,
    *,
    principal: str = "",
) -> str:
    for name, value in (("method", method), ("target", target), ("principal", principal)):
        if not isinstance(value, str):
            raise TypeError(f"{name} must be a string")
    if not isinstance(body, bytes):
        raise TypeError("body must be bytes")
    # HTTP method tokens are case-sensitive, so preserve the caller's exact token.
    parts = [method.encode(), target.encode(), principal.encode(), body]
    framed = b"".join(len(part).to_bytes(8, "big") + part for part in parts)
    return hashlib.sha256(framed).hexdigest()


class SQLiteIdempotencyLedger:
    def __init__(self, path: str | Path):
        # Validate before touching the filesystem: str(None) would otherwise
        # silently create a database file literally named "None".
        if not isinstance(path, (str, Path)):
            raise TypeError("path must be a str or pathlib.Path")
        raw_path = str(path)
        if raw_path == ":memory:":
            raise ValueError("use a file path so claims survive across connections")
        if not raw_path:
            raise ValueError("path must not be empty")
        self.path = str(Path(raw_path).resolve())
        if Path(self.path).is_dir():
            raise ValueError("path must name a file, not a directory")
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        connection = self._connection()
        try:
            connection.execute("PRAGMA journal_mode = WAL")
            connection.execute(
                "CREATE TABLE IF NOT EXISTS idempotency_records ("
                "key TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, "
                "state TEXT NOT NULL CHECK(state IN ('pending','complete')), "
                "owner TEXT, status INTEGER, headers_json TEXT, body BLOB, "
                "created_at REAL NOT NULL, updated_at REAL NOT NULL)"
            )
        finally:
            connection.close()

    def _connection(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.path, timeout=5, isolation_level=None)
        connection.execute("PRAGMA busy_timeout = 5000")
        return connection

    def claim(self, key: str, fingerprint: str, *, now: float | None = None) -> Decision:
        for name, value in (("key", key), ("fingerprint", fingerprint)):
            if not isinstance(value, str):
                raise TypeError(f"{name} must be a string")
        if not key or not fingerprint:
            raise ValueError("key and fingerprint must not be empty")
        current = self._current_time(now)
        connection = self._connection()
        try:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT fingerprint,state,owner,status,headers_json,body "
                "FROM idempotency_records WHERE key=?",
                (key,),
            ).fetchone()
            if row is None:
                owner = secrets.token_urlsafe(24)
                connection.execute(
                    "INSERT INTO idempotency_records "
                    "(key,fingerprint,state,owner,created_at,updated_at) "
                    "VALUES (?,?,'pending',?,?,?)",
                    (key, fingerprint, owner, current, current),
                )
                connection.commit()
                return Decision(DecisionKind.NEW, lease=Lease(key, fingerprint, owner))

            stored_fingerprint, state, owner, status, headers_json, body = row
            connection.commit()
            if stored_fingerprint != fingerprint:
                return Decision(DecisionKind.KEY_REUSED)
            if state == "complete":
                response = StoredResponse(
                    int(status), json.loads(headers_json), bytes(body)
                )
                return Decision(DecisionKind.REPLAY, response=response)
            return Decision(DecisionKind.IN_PROGRESS)
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()

    def complete(
        self,
        lease: Lease,
        *,
        status: int,
        headers: Mapping[str, str],
        body: bytes,
        now: float | None = None,
    ) -> None:
        if not isinstance(lease, Lease):
            raise TypeError("lease must be the Lease returned by claim")
        if not isinstance(status, int) or not 100 <= status <= 599:
            raise ValueError("status must be an integer HTTP status code")
        if not isinstance(body, bytes):
            raise TypeError("body must be bytes")
        response_headers = dict(headers)
        if any(
            not isinstance(name, str) or not isinstance(value, str)
            for name, value in response_headers.items()
        ):
            raise TypeError("header names and values must be strings")
        current = self._current_time(now)
        serialized = json.dumps(response_headers, sort_keys=True, separators=(",", ":"))
        connection = self._connection()
        try:
            connection.execute("BEGIN IMMEDIATE")
            cursor = connection.execute(
                "UPDATE idempotency_records SET state='complete',owner=NULL,"
                "status=?,headers_json=?,body=?,updated_at=? "
                "WHERE key=? AND fingerprint=? AND state='pending' AND owner=?",
                (status, serialized, body, current, lease.key, lease.fingerprint, lease.owner),
            )
            if cursor.rowcount != 1:
                raise LostLease("the pending record no longer belongs to this request")
            connection.commit()
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()

    def abandon(self, lease: Lease) -> None:
        if not isinstance(lease, Lease):
            raise TypeError("lease must be the Lease returned by claim")
        connection = self._connection()
        try:
            connection.execute("BEGIN IMMEDIATE")
            cursor = connection.execute(
                "DELETE FROM idempotency_records "
                "WHERE key=? AND fingerprint=? AND state='pending' AND owner=?",
                (lease.key, lease.fingerprint, lease.owner),
            )
            if cursor.rowcount != 1:
                raise LostLease("the pending record no longer belongs to this request")
            connection.commit()
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()

    @staticmethod
    def _current_time(now: float | None) -> float:
        if now is None:
            return time.time()
        if type(now) not in (int, float):
            raise TypeError("now must be a number")
        try:
            current = float(now)
        except OverflowError as error:
            raise ValueError("now must be finite") from error
        if not math.isfinite(current):
            raise ValueError("now must be finite")
        return current
