"""Verify the same contracts served by uvicorn, using an isolated registry and queue."""

import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from app.dispatch_feature import (
    BacklogQuery,
    Delivery,
    Expectation,
    Lease,
    Receipt,
    ReplayApprovalRequest,
    acknowledge,
    approve_replay,
    claim,
    enqueue,
    jobs,
    list_expectations,
    query_backlog,
    read_backlog,
    record_expectation,
    seed_c19,
    split_reference,
    trace_backlog,
)
from app.intake_fields import PAYLOADS
from fastapi import HTTPException
from pydantic import ValidationError


class DispatchTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(
            patch.dict(os.environ, {"DISPATCH_DB": str(Path(temp) / "deliveries.db")})
        )

    def test_acknowledgement_and_replay(self):
        delivery = Delivery(reference="example", message="检查回执")
        original = enqueue(delivery)
        lease = claim(Lease(worker="one"))
        self.assertEqual(lease["id"], original["id"])
        with self.assertRaises(HTTPException) as error:
            acknowledge(original["id"], Receipt(token="stale"))
        self.assertEqual(error.exception.status_code, 409)
        acknowledge(original["id"], Receipt(token=lease["token"]))
        self.assertEqual(enqueue(delivery)["state"], "已完成")
        self.assertEqual(len(jobs()), 1)

    def test_field_contracts_match_openapi(self):
        for key, model in PAYLOADS.items():
            with self.subTest(key=key):
                schema = model.model_json_schema()
                values = {field: "记录" for field in schema["required"]}
                self.assertEqual(
                    model(**values).model_dump(by_alias=True, exclude_none=True), values
                )
                with self.assertRaises(ValidationError):
                    model(**(values | {"未知字段": "无效"}))
                with self.assertRaises(ValidationError):
                    model()

    def test_reference_parses_node_and_sequence(self):
        self.assertEqual(split_reference("C19-53"), ("C19", 53))
        self.assertEqual(split_reference("past-due"), (None, None))


class BacklogTests(unittest.TestCase):
    """C19, 51—56: the last sequence is 56, but 51/53/55 are the open backlog."""

    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(
            patch.dict(os.environ, {"DISPATCH_DB": str(Path(temp) / "deliveries.db")})
        )
        seed_c19()

    def voucher(self, size=2, page=1):
        result = query_backlog(
            BacklogQuery(node="C19", start=51, end=56, size=size, page=page)
        )
        self.assertEqual(result["total"], 3)
        self.assertEqual([item["seq"] for item in result["items"]],
                         [51, 53] if size == 2 and page == 1 else
                         [51, 53, 55])
        return result

    def test_states_are_distinct_and_last_seq_is_not_completion(self):
        # 51 and 55 have delivery rows that are not receipted; 52/54/56 are
        # receipted and must not look like backlog just because 56 is the last seq.
        first = self.voucher(size=20)
        states = {item["seq"]: item["state"] for item in first["items"]}
        self.assertEqual(states, {51: "未发出", 53: "未发出", 55: "未发出"})
        self.assertEqual(
            [item["seq"] for item in list_expectations(node="C19", state="已有回执")["items"]],
            [],
        )
        record_expectation(Expectation(node="C19", sequence=57))
        listed = list_expectations(node="C19")
        self.assertEqual([item["seq"] for item in listed["items"]], [57])
        self.assertEqual(
            [item["seq"] for item in list_expectations(node="C19", state="未发出")["items"]],
            [57],
        )

    def test_late_confirmation_is_traced_and_not_replayed(self):
        first = self.voucher()
        voucher = first["voucher"]
        # 53 confirms only after the first page was read.
        lease = claim(Lease(worker="node-01", reference="C19-53"))
        acknowledge(lease["id"], Receipt(token=lease["token"]))

        with self.assertRaises(HTTPException) as error:
            approve_replay(
                ReplayApprovalRequest(voucher=voucher, sequence=53, reason="补发")
            )
        self.assertEqual(error.exception.status_code, 409)

        second = read_backlog(voucher, page=2, size=2, after=first["boundary"]["after"])
        self.assertEqual([item["seq"] for item in second["items"]], [55])
        seen = [item["seq"] for item in first["items"]] + \
               [item["seq"] for item in second["items"]]
        self.assertEqual(seen, [51, 53, 55])
        self.assertEqual(len(seen), len(set(seen)))

        trace = trace_backlog(voucher, 53)
        self.assertEqual(trace["snapshot_state"], "未发出")
        self.assertEqual(trace["current_state"], "已有回执")
        self.assertIn("凭证签发时", trace["why_in_old_list"])
        self.assertEqual(
            [event["kind"] for event in trace["events"]],
            ["登记投递", "领取租约", "完成回执"],
        )

    def test_replay_targets_the_open_interval_and_closed_entries_are_refused(self):
        first = self.voucher(size=10)
        voucher = first["voucher"]
        # 51 is open and has an original delivery: approval is allowed once.
        approved = approve_replay(
            ReplayApprovalRequest(voucher=voucher, sequence=51, reason="原投递失败")
        )
        self.assertEqual(approved["reference"], "C19-51")
        self.assertTrue(approved["redispatch_allowed"])
        with self.assertRaises(HTTPException) as error:
            approve_replay(
                ReplayApprovalRequest(voucher=voucher, sequence=51, reason="again")
            )
        self.assertEqual(error.exception.status_code, 409)
        # 52 already had a receipt, so it was never in the signed window and
        # is refused as already closed rather than as an open replay target.
        with self.assertRaises(HTTPException) as error:
            approve_replay(
                ReplayApprovalRequest(voucher=voucher, sequence=52, reason="补发")
            )
        self.assertEqual(error.exception.status_code, 409)
        # A new voucher cannot smuggle the same 51 through again.
        fresh = self.voucher(size=10)
        with self.assertRaises(HTTPException) as error:
            approve_replay(
                ReplayApprovalRequest(voucher=fresh["voucher"], sequence=51, reason="x")
            )
        self.assertEqual(error.exception.status_code, 409)

    def test_running_lease_is_neither_unsent_nor_replayable(self):
        lease = claim(Lease(worker="node-01", reference="C19-55"))
        self.assertEqual(lease["id"], 5)
        first = self.voucher(size=10)
        with self.assertRaises(HTTPException) as error:
            approve_replay(
                ReplayApprovalRequest(voucher=first["voucher"], sequence=55, reason="x")
            )
        self.assertEqual(error.exception.status_code, 409)
        # Claiming an in-flight original again would double dispatch it.
        with self.assertRaises(HTTPException) as error:
            claim(Lease(worker="node-02", reference="C19-55"))
        self.assertEqual(error.exception.status_code, 409)

    def test_voucher_continuation_keeps_snapshot_boundary(self):
        first = self.voucher()
        continued = query_backlog(
            BacklogQuery(node="C19", voucher=first["voucher"], page=2, size=2,
                         after=first["boundary"]["after"])
        )
        self.assertEqual([item["seq"] for item in continued["items"]], [55])
        self.assertEqual(continued["boundary"]["remaining"], 0)
        self.assertIsNone(continued["boundary"]["next_page"])

    def test_registered_gaps_cover_numbers_without_deliveries(self):
        record_expectation(Expectation(node="C19", sequence=57))
        result = query_backlog(BacklogQuery(node="C19", start=51, end=57, size=20))
        self.assertEqual([item["seq"] for item in result["items"]], [51, 53, 55, 57])
        self.assertFalse(result["items"][-1]["has_original"])
        with self.assertRaises(HTTPException) as error:
            approve_replay(
                ReplayApprovalRequest(voucher=result["voucher"], sequence=57, reason="x")
            )
        self.assertEqual(error.exception.status_code, 409)


class SchemaTests(unittest.TestCase):
    def test_delivery_schema_extension_does_not_break_old_rows(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        path = Path(temp) / "legacy.db"
        with sqlite3.connect(path) as conn:
            conn.execute(
                "CREATE TABLE deliveries (id INTEGER PRIMARY KEY, reference TEXT UNIQUE "
                "NOT NULL, message TEXT NOT NULL, worker TEXT, token TEXT, expires REAL, "
                "done INTEGER NOT NULL DEFAULT 0)"
            )
        self.enterContext(patch.dict(os.environ, {"DISPATCH_DB": str(path)}))
        self.assertEqual(enqueue(Delivery(reference="C19-51", message="旧库"))["state"], "待领取")
