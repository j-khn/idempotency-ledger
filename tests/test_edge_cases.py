from concurrent.futures import ThreadPoolExecutor
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from idempotency_ledger import (
    DecisionKind,
    LostLease,
    SQLiteIdempotencyLedger,
    request_fingerprint,
)


class IdempotencyLedgerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.ledger = SQLiteIdempotencyLedger(Path(self.temp.name) / "ledger.sqlite3")
        self.fingerprint = request_fingerprint(
            "POST", "/orders", b'{"sku":"book"}', principal="customer-1"
        )

    def tearDown(self):
        self.temp.cleanup()

    def test_claim_conflict_and_exact_response_replay(self):
        first = self.ledger.claim("key-1", self.fingerprint, now=10)
        self.assertIs(first.kind, DecisionKind.NEW)
        self.assertIsNotNone(first.lease)
        self.assertIs(self.ledger.claim("key-1", self.fingerprint).kind, DecisionKind.IN_PROGRESS)

        other = request_fingerprint("POST", "/orders", b'{"sku":"pen"}', principal="customer-1")
        self.assertIs(self.ledger.claim("key-1", other).kind, DecisionKind.KEY_REUSED)

        self.ledger.complete(
            first.lease, status=201, headers={"content-type": "application/json"},
            body=b'{"id":"order-7"}', now=13,
        )
        replay = self.ledger.claim("key-1", self.fingerprint)
        self.assertIs(replay.kind, DecisionKind.REPLAY)
        self.assertEqual(replay.response.status, 201)
        self.assertEqual(replay.response.headers["content-type"], "application/json")
        self.assertEqual(replay.response.body, b'{"id":"order-7"}')

    def test_concurrent_same_key_has_one_winner(self):
        with ThreadPoolExecutor(max_workers=2) as pool:
            decisions = list(pool.map(
                lambda _: self.ledger.claim("race-key", self.fingerprint), range(2)
            ))
        self.assertCountEqual(
            [decision.kind for decision in decisions],
            [DecisionKind.NEW, DecisionKind.IN_PROGRESS],
        )

    def test_stale_owner_cannot_complete(self):
        decision = self.ledger.claim("key-2", self.fingerprint, now=10)
        stale = replace(decision.lease, owner="another-owner")
        with self.assertRaises(LostLease):
            self.ledger.complete(stale, status=200, headers={}, body=b"ok", now=11)

    def test_fractional_status_does_not_complete_pending_claim(self):
        decision = self.ledger.claim("key-3", self.fingerprint, now=10)
        with self.assertRaises(ValueError):
            self.ledger.complete(decision.lease, status=200.5, headers={}, body=b"ok", now=11)
        self.assertIs(self.ledger.claim("key-3", self.fingerprint).kind, DecisionKind.IN_PROGRESS)
        self.ledger.complete(decision.lease, status=201, headers={}, body=b"ok", now=12)
        replay = self.ledger.claim("key-3", self.fingerprint)
        self.assertEqual(replay.response.status, 201)

    def test_non_string_headers_do_not_complete_pending_claim(self):
        decision = self.ledger.claim("key-4", self.fingerprint, now=10)
        for headers in ({"retry-after": 1}, {1: "retry-after"}):
            with self.subTest(headers=headers):
                with self.assertRaises(TypeError):
                    self.ledger.complete(
                        decision.lease, status=200, headers=headers, body=b"ok", now=11
                    )
                self.assertIs(
                    self.ledger.claim("key-4", self.fingerprint).kind,
                    DecisionKind.IN_PROGRESS,
                )

        self.ledger.complete(
            decision.lease, status=200, headers={"retry-after": "1"}, body=b"ok", now=12
        )
        replay = self.ledger.claim("key-4", self.fingerprint)
        self.assertEqual(replay.response.headers, {"retry-after": "1"})

    def test_fingerprint_includes_method_target_and_principal(self):
        base = request_fingerprint("POST", "/orders", b"same", principal="a")
        self.assertNotEqual(base, request_fingerprint("PUT", "/orders", b"same", principal="a"))
        self.assertNotEqual(base, request_fingerprint("POST", "/other", b"same", principal="a"))
        self.assertNotEqual(base, request_fingerprint("POST", "/orders", b"same", principal="b"))

    def test_fingerprint_preserves_case_sensitive_method_token(self):
        self.assertNotEqual(
            request_fingerprint("GET", "/orders", b""),
            request_fingerprint("get", "/orders", b""),
        )


if __name__ == "__main__":
    unittest.main()
