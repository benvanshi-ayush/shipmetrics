"""Unit tests for monthly replay point-in-time derivation and manifest generation."""

from datetime import datetime
from pathlib import Path

from ingestion.replay import (
    derive_order_snapshot,
    derive_review_snapshot,
    generate_batches,
    month_bounds,
)


def test_derive_order_snapshot_masks_future_timestamps_and_derives_status():
    row = {
        "order_id": "ord-1",
        "customer_id": "cust-1",
        "order_status": "delivered",
        "order_purchase_timestamp": "2018-01-25 10:00:00",
        "order_approved_at": "2018-01-26 12:00:00",
        "order_delivered_carrier_date": "2018-02-02 09:00:00",
        "order_delivered_customer_date": "2018-02-10 15:00:00",
        "order_estimated_delivery_date": "2018-02-15 00:00:00",
    }

    # Month 1 (Jan): only purchase and approval are known
    s1, e1 = month_bounds("2018-01")
    snap_jan, events_jan = derive_order_snapshot(row, s1, e1)
    assert snap_jan is not None
    assert snap_jan["order_status"] == "approved"
    assert snap_jan["order_approved_at"] == "2018-01-26 12:00:00"
    assert snap_jan["order_delivered_carrier_date"] == ""
    assert snap_jan["order_delivered_customer_date"] == ""
    assert [e["event_type"] for e in events_jan] == ["purchased", "approved"]

    # Month 2 (Feb): carrier handover and delivery arrive
    s2, e2 = month_bounds("2018-02")
    snap_feb, events_feb = derive_order_snapshot(row, s2, e2)
    assert snap_feb is not None
    assert snap_feb["order_status"] == "delivered"
    assert snap_feb["order_delivered_carrier_date"] == "2018-02-02 09:00:00"
    assert snap_feb["order_delivered_customer_date"] == "2018-02-10 15:00:00"
    assert [e["event_type"] for e in events_feb] == ["handed_to_carrier", "delivered"]


def test_derive_order_snapshot_excludes_future_order():
    row = {
        "order_id": "ord-future",
        "customer_id": "cust-2",
        "order_status": "delivered",
        "order_purchase_timestamp": "2018-03-01 08:00:00",
        "order_approved_at": "2018-03-01 09:00:00",
        "order_delivered_carrier_date": "2018-03-02 10:00:00",
        "order_delivered_customer_date": "2018-03-05 14:00:00",
        "order_estimated_delivery_date": "2018-03-10 00:00:00",
    }
    s1, e1 = month_bounds("2018-02")
    snap, events = derive_order_snapshot(row, s1, e1)
    assert snap is None
    assert events == []


def test_derive_review_snapshot_masks_future_answer():
    rev = {
        "review_id": "rev-1",
        "order_id": "ord-1",
        "review_score": "5",
        "review_comment_title": "",
        "review_comment_message": "great",
        "review_creation_date": "2018-01-30 00:00:00",
        "review_answer_timestamp": "2018-02-03 10:00:00",
    }
    s1, e1 = month_bounds("2018-01")
    snap_jan = derive_review_snapshot(rev, s1, e1)
    assert snap_jan is not None
    assert snap_jan["review_answer_timestamp"] == ""

    s2, e2 = month_bounds("2018-02")
    snap_feb = derive_review_snapshot(rev, s2, e2)
    assert snap_feb is not None
    assert snap_feb["review_answer_timestamp"] == "2018-02-03 10:00:00"
