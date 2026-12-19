# Idempotency Ledger

> **Status:** Early-stage reference implementation; APIs may change.

A small SQLite primitive for predictable HTTP retries.

A client may time out after the server commits a payment or order. This ledger claims an idempotency key, binds it to a request fingerprint, and stores response bytes for replay.
Relative database paths are resolved when the ledger is created, so changing the process working directory later will not redirect operations to a different database.

## ✨ Example

~~~python
from idempotency_ledger import DecisionKind, SQLiteIdempotencyLedger, request_fingerprint

ledger = SQLiteIdempotencyLedger("service.sqlite3")
fingerprint = request_fingerprint("POST", "/orders", body, principal="customer-42")
decision = ledger.claim("checkout-9d7", fingerprint)

if decision.kind is DecisionKind.REPLAY:
    return decision.response
if decision.kind is DecisionKind.IN_PROGRESS:
    return {"status": 409, "retry_after": 1}
if decision.kind is DecisionKind.KEY_REUSED:
    return {"status": 422, "error": "key belongs to a different request"}

response = create_order()
ledger.complete(decision.lease, status=201, headers={}, body=response)
~~~

Completed requests replay the stored status, headers, and body. A duplicate while work is pending receives an explicit in-flight result. Include every request field that changes business meaning when you build the fingerprint; the helper includes method, target, principal, and body.

## Edge cases covered

- Concurrent claims serialize through SQLite's immediate write transaction.
- Reusing a key with a different request fingerprint is rejected.
- A process crash leaves an inspectable pending row instead of silently repeating unknown work.
- Only the claim owner can complete or abandon a pending row.
- `complete` and `abandon` require the `Lease` returned by `claim`; any other value, such as `None` from a replay decision, raises `TypeError` before storage is touched.
- Response bytes are replayed without JSON re-serialization.
- Non-integer HTTP statuses are rejected before a claim is completed.
- Response header names and values must be strings before a claim is completed.
- Non-string request method, target, or principal values are rejected when building a fingerprint.
- Non-string keys or fingerprints are rejected by `claim`, so a retry cannot be misreported as key reuse after SQLite coerces the value.
- Database paths must be a `str` or `pathlib.Path` naming a file; `None`, empty paths, and directories are rejected before any file or directory is created.

## Install

~~~sh
python -m pip install .
~~~

## Important guarantee

This does not make an external side effect exactly-once. If a process crashes after a payment provider accepts a charge but before the response is stored, the record remains pending for investigation. Framework middleware and vendor SDKs already offer idempotency support. This helper is a low-level SQLite reference with explicit pending-state behavior. It uses its own connections, so it cannot atomically commit arbitrary domain tables with the stored response. If that guarantee matters, integrate the ledger table into the application's transaction on a shared connection. Do not automatically reclaim an uncertain pending key unless repeating the operation is safe. Completed records are retained indefinitely in this first version; add an application-specific retention window before using it at scale.

## License

MIT.
