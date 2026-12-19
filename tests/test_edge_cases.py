from concurrent.futures import ThreadPoolExecutor
import os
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

    def test_only_owner_can_abandon_pending_claim(self):
        decision = self.ledger.claim("key-abandon", self.fingerprint, now=10)
        stale = replace(decision.lease, owner="another-owner")
        with self.assertRaises(LostLease):
            self.ledger.abandon(stale)
        self.assertIs(
            self.ledger.claim("key-abandon", self.fingerprint).kind,
            DecisionKind.IN_PROGRESS,
        )

        self.ledger.abandon(decision.lease)
        retry = self.ledger.claim("key-abandon", self.fingerprint, now=20)
        self.assertIs(retry.kind, DecisionKind.NEW)
        self.assertIsNot(retry.lease.owner, decision.lease.owner)

    def test_completed_claim_cannot_be_abandoned(self):
        decision = self.ledger.claim("key-done", self.fingerprint, now=10)
        self.ledger.complete(decision.lease, status=200, headers={}, body=b"ok", now=11)
        with self.assertRaises(LostLease):
            self.ledger.abandon(decision.lease)
        replay = self.ledger.claim("key-done", self.fingerprint)
        self.assertIs(replay.kind, DecisionKind.REPLAY)
        self.assertEqual(replay.response.body, b"ok")

    def test_completed_claim_cannot_be_completed_again(self):
        decision = self.ledger.claim("key-twice", self.fingerprint, now=10)
        self.ledger.complete(decision.lease, status=201, headers={}, body=b"first", now=11)
        with self.assertRaises(LostLease):
            self.ledger.complete(decision.lease, status=500, headers={}, body=b"second", now=12)
        replay = self.ledger.claim("key-twice", self.fingerprint)
        self.assertIs(replay.kind, DecisionKind.REPLAY)
        self.assertEqual(replay.response.status, 201)
        self.assertEqual(replay.response.body, b"first")

    def test_abandoned_claim_cannot_be_completed_by_stale_lease(self):
        decision = self.ledger.claim("key-abandoned", self.fingerprint, now=10)
        self.ledger.abandon(decision.lease)
        with self.assertRaises(LostLease):
            self.ledger.complete(decision.lease, status=200, headers={}, body=b"stale", now=11)

        retry = self.ledger.claim("key-abandoned", self.fingerprint, now=12)
        self.assertIs(retry.kind, DecisionKind.NEW)
        self.ledger.complete(retry.lease, status=201, headers={}, body=b"fresh", now=13)
        replay = self.ledger.claim("key-abandoned", self.fingerprint, now=14)
        self.assertIs(replay.kind, DecisionKind.REPLAY)
        self.assertEqual(replay.response.status, 201)
        self.assertEqual(replay.response.body, b"fresh")

    def test_fractional_status_does_not_complete_pending_claim(self):
        decision = self.ledger.claim("key-3", self.fingerprint, now=10)
        with self.assertRaises(ValueError):
            self.ledger.complete(decision.lease, status=200.5, headers={}, body=b"ok", now=11)
        self.assertIs(self.ledger.claim("key-3", self.fingerprint).kind, DecisionKind.IN_PROGRESS)
        self.ledger.complete(decision.lease, status=201, headers={}, body=b"ok", now=12)
        replay = self.ledger.claim("key-3", self.fingerprint)
        self.assertEqual(replay.response.status, 201)

    def test_out_of_range_status_does_not_complete_pending_claim(self):
        decision = self.ledger.claim("key-range", self.fingerprint, now=10)
        for status in (99, 600, True, "200", None):
            with self.subTest(status=status):
                with self.assertRaises(ValueError):
                    self.ledger.complete(
                        decision.lease, status=status, headers={}, body=b"ok", now=11
                    )
                self.assertIs(
                    self.ledger.claim("key-range", self.fingerprint).kind,
                    DecisionKind.IN_PROGRESS,
                )
        self.ledger.complete(decision.lease, status=100, headers={}, body=b"ok", now=12)
        replay = self.ledger.claim("key-range", self.fingerprint)
        self.assertIs(replay.kind, DecisionKind.REPLAY)
        self.assertEqual(replay.response.status, 100)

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

    def test_non_bytes_body_does_not_complete_pending_claim(self):
        # A str body is a common mistake (e.g. json.dumps without .encode()); it must
        # not be stored, or replay would return something other than the sent bytes.
        decision = self.ledger.claim("key-body", self.fingerprint, now=10)
        for body in ("{}", None):
            with self.subTest(body=body):
                with self.assertRaises(TypeError):
                    self.ledger.complete(
                        decision.lease, status=200, headers={}, body=body, now=11
                    )
                self.assertIs(
                    self.ledger.claim("key-body", self.fingerprint).kind,
                    DecisionKind.IN_PROGRESS,
                )

        self.ledger.complete(decision.lease, status=200, headers={}, body=b"{}", now=12)
        replay = self.ledger.claim("key-body", self.fingerprint)
        self.assertEqual(replay.response.body, b"{}")

    def test_non_finite_timestamps_do_not_change_claim_state(self):
        invalid_times = (float("nan"), float("inf"), float("-inf"), 10**1000)
        for index, now in enumerate(invalid_times):
            with self.subTest(operation="claim", now=now):
                with self.assertRaises(ValueError):
                    self.ledger.claim(f"key-invalid-time-{index}", self.fingerprint, now=now)
                retry = self.ledger.claim(
                    f"key-invalid-time-{index}", self.fingerprint, now=10
                )
                self.assertIs(retry.kind, DecisionKind.NEW)

        decision = self.ledger.claim("key-complete-time", self.fingerprint, now=10)
        for now in invalid_times:
            with self.subTest(operation="complete", now=now):
                with self.assertRaises(ValueError):
                    self.ledger.complete(
                        decision.lease, status=200, headers={}, body=b"ok", now=now
                    )
                self.assertIs(
                    self.ledger.claim("key-complete-time", self.fingerprint).kind,
                    DecisionKind.IN_PROGRESS,
                )

        self.ledger.complete(
            decision.lease, status=200, headers={}, body=b"ok", now=11
        )
        replay = self.ledger.claim("key-complete-time", self.fingerprint, now=12)
        self.assertIs(replay.kind, DecisionKind.REPLAY)
        self.assertEqual(replay.response.body, b"ok")

    def test_fingerprint_includes_method_target_and_principal(self):
        base = request_fingerprint("POST", "/orders", b"same", principal="a")
        self.assertNotEqual(base, request_fingerprint("PUT", "/orders", b"same", principal="a"))
        self.assertNotEqual(base, request_fingerprint("POST", "/other", b"same", principal="a"))
        self.assertNotEqual(base, request_fingerprint("POST", "/orders", b"same", principal="b"))

    def test_relative_path_stays_anchored_after_chdir(self):
        original_cwd = Path.cwd()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            workdir = root / "work"
            elsewhere = root / "elsewhere"
            workdir.mkdir()
            elsewhere.mkdir()
            try:
                os.chdir(workdir)
                ledger = SQLiteIdempotencyLedger("data/ledger.sqlite3")
                expected_path = (workdir / "data/ledger.sqlite3").resolve()
                first = ledger.claim("key", self.fingerprint, now=1)

                os.chdir(elsewhere)
                self.assertIs(
                    ledger.claim("key", self.fingerprint, now=2).kind,
                    DecisionKind.IN_PROGRESS,
                )
                ledger.complete(first.lease, status=201, headers={}, body=b"ok", now=3)
                replay = ledger.claim("key", self.fingerprint, now=4)

                self.assertEqual(ledger.path, str(expected_path))
                self.assertEqual(replay.response.body, b"ok")
                self.assertTrue(expected_path.exists())
                self.assertFalse((elsewhere / "data/ledger.sqlite3").exists())
            finally:
                os.chdir(original_cwd)

    def test_fingerprint_preserves_case_sensitive_method_token(self):
        self.assertNotEqual(
            request_fingerprint("GET", "/orders", b""),
            request_fingerprint("get", "/orders", b""),
        )

    def test_fingerprint_rejects_non_string_components(self):
        for args, kwargs in (
            ((None, "/orders", b""), {}),
            (("POST", 7, b""), {}),
            (("POST", "/orders", b""), {"principal": None}),
        ):
            with self.subTest(args=args, kwargs=kwargs):
                with self.assertRaises(TypeError):
                    request_fingerprint(*args, **kwargs)

    def test_claim_rejects_non_string_key_or_fingerprint(self):
        # SQLite's TEXT affinity would store 12345 as "12345", so a retry that
        # passes the same int again would compare unequal and look like key reuse.
        for key, fingerprint in (("key-int-fp", 12345), (7, self.fingerprint)):
            with self.subTest(key=key, fingerprint=fingerprint):
                with self.assertRaises(TypeError):
                    self.ledger.claim(key, fingerprint)
        self.assertIs(
            self.ledger.claim("key-int-fp", self.fingerprint).kind, DecisionKind.NEW
        )

    def test_complete_and_abandon_reject_non_lease_before_touching_storage(self):
        decision = self.ledger.claim("key-non-lease", self.fingerprint)
        for lease in (None, {"key": "key-non-lease"}):
            with self.subTest(lease=lease):
                with self.assertRaises(TypeError):
                    self.ledger.complete(lease, status=200, headers={}, body=b"ok")
                with self.assertRaises(TypeError):
                    self.ledger.abandon(lease)
        self.assertIs(
            self.ledger.claim("key-non-lease", self.fingerprint).kind,
            DecisionKind.IN_PROGRESS,
        )
        self.ledger.complete(decision.lease, status=200, headers={}, body=b"ok")
        replay = self.ledger.claim("key-non-lease", self.fingerprint)
        self.assertIs(replay.kind, DecisionKind.REPLAY)
        self.assertEqual(replay.response.body, b"ok")

    def test_invalid_inputs_are_rejected_before_touching_storage(self):
        with self.assertRaises(ValueError):
            SQLiteIdempotencyLedger(":memory:")
        with self.assertRaises(ValueError):
            self.ledger.claim("", self.fingerprint)
        with self.assertRaises(ValueError):
            self.ledger.claim("key-empty-fp", "")
        with self.assertRaises(TypeError):
            request_fingerprint("POST", "/orders", "not-bytes")
        self.assertIs(
            self.ledger.claim("key-empty-fp", self.fingerprint).kind, DecisionKind.NEW
        )

    def test_constructor_rejects_invalid_paths_before_creating_files(self):
        original_cwd = Path.cwd()
        with tempfile.TemporaryDirectory() as directory:
            try:
                os.chdir(directory)
                with self.assertRaises(TypeError):
                    SQLiteIdempotencyLedger(None)
                with self.assertRaises(ValueError):
                    SQLiteIdempotencyLedger("")
                with self.assertRaises(ValueError):
                    SQLiteIdempotencyLedger(".")
                with self.assertRaises(ValueError):
                    SQLiteIdempotencyLedger(Path(directory))
                self.assertEqual(os.listdir(directory), [])
            finally:
                os.chdir(original_cwd)


if __name__ == "__main__":
    unittest.main()
