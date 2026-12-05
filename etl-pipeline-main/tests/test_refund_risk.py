"""Tests for the refund risk model."""
import json
from datetime import datetime

import pandas as pd
import pytest

from src.ml import refund_risk as risk
from tests.helpers import RecordingDB


@pytest.fixture(scope="module")
def labelled(built_warehouse):
    ok, path, data = built_warehouse
    assert ok
    frame = risk.load_features(path)
    abusers = set(data.manifest["refund_abuser_user_ids"])
    return path, data, frame, risk.label(frame, abusers)


def ticket(**overrides):
    """One ml_refund_features row for a normal, unremarkable refund."""
    row = {
        "ticket_id": "TICKET-x", "transaction_id": "TI-x", "user_id": "U-x",
        "raised_at": datetime(2026, 12, 1, 12), "claimed_amount": 1000, "price": 1000,
        "decision": "accepted", "hours_since_purchase": 30.0, "claim_ratio": 1.0,
        "is_repeat_ticket": False, "prior_purchases": 6, "prior_refund_tickets": 0,
        "prior_refund_rate": 0.0, "prior_inflated_claims": 0, "prior_repeat_tickets": 0,
        "prior_median_hours_to_refund": None, "customer_tenure_days": 60, "is_prime": True,
    }
    row.update(overrides)
    return row


def test_features_exclude_leaky_columns():
    for column in ("decision", "reject_reason", "user_id", "ticket_id", "raised_at", "transaction_found"):
        assert column not in risk.FEATURES


def test_feature_matrix_handles_booleans_and_missing_values():
    X = risk.feature_matrix(pd.DataFrame([ticket(is_prime=None, is_repeat_ticket=True)]))
    assert X.loc[0, "is_repeat_ticket"] == 1.0
    assert pd.isna(X.loc[0, "is_prime"]) and pd.isna(X.loc[0, "prior_median_hours_to_refund"])


def test_model_beats_the_rule_on_newer_tickets(labelled):
    _, _, frame, y = labelled
    ev = risk.evaluate(frame, y)
    newer = ev["newer_tickets"]
    assert newer["model"]["auc"] > 0.9
    assert newer["model"]["recall"] > newer["rule"]["recall"] + 0.3
    assert newer["model"]["precision"] > 0.8
    assert newer["of_which_model_flags"] > newer["abusive_accepted_by_rule"] / 2


def test_model_generalises_to_unseen_customers(labelled):
    _, _, frame, y = labelled
    assert risk.evaluate(frame, y)["new_customers"]["model"]["auc"] > 0.85


def test_scores_and_reasons(labelled):
    _, _, frame, y = labelled
    model = risk.train(frame, y)
    suspicious = ticket(ticket_id="T-bad", hours_since_purchase=0.5, claim_ratio=1.2, claimed_amount=1200,
                        prior_purchases=4, prior_refund_tickets=4, prior_refund_rate=1.0,
                        prior_inflated_claims=2, prior_median_hours_to_refund=2.0, is_prime=False)
    scored = risk.score(model, pd.DataFrame([ticket(ticket_id="T-ok"), suspicious])).set_index("ticket_id")

    assert scored.loc["T-ok", "risk_level"] == "low"
    assert scored.loc["T-bad", "risk_level"] == "high"
    reasons = " | ".join(scored.loc["T-bad", "reasons"])
    assert "30 min after purchase" in reasons
    assert len(scored.loc["T-bad", "reasons"]) <= risk.MAX_REASONS
    assert scored.loc["T-ok", "reasons"] == []


def test_reason_wording():
    row = pd.Series(ticket(prior_refund_tickets=1, prior_purchases=1, prior_inflated_claims=2, claim_ratio=1.25))
    assert risk._reason("prior_refund_rate", row) == "1 earlier refund request on 1 purchase"
    assert risk._reason("prior_inflated_claims", row) == "2 earlier claims above the price paid"
    assert risk._reason("claim_ratio", row) == "claims 125% of the price paid"
    assert risk._reason("claim_ratio", pd.Series(ticket())) is None  # not over-claiming


def test_write_scores_serialises_rows():
    scores = pd.DataFrame([{
        "ticket_id": "T1", "transaction_id": "TI1", "user_id": "U1", "raised_at": pd.Timestamp("2026-12-01 10:00"),
        "claimed_amount": float("nan"), "price": 500, "risk_score": 0.91, "risk_level": "high",
        "reasons": ["refund asked 20 min after purchase"], "rule_decision": "accepted",
    }])
    db = RecordingDB()
    assert risk.write_scores(db, scores, "v1") == 1
    row = db.rows_written("refund_risk_score")[0]
    assert row[0] == "T1" and row[4] is None and row[6] == 0.91
    assert json.loads(row[8]) == ["refund asked 20 min after purchase"]
    assert row[-1] == "v1"


def test_run_trains_then_reuses_the_saved_model(labelled, tmp_path):
    path, data, frame, _ = labelled
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps(data.manifest, default=str), encoding="utf-8")
    db = RecordingDB()

    first = risk.run_refund_risk(db, path, str(manifest), tmp_path / "models")
    assert first["status"] == "success" and first["trained"]
    assert first["scored"] == len(frame)
    assert risk.load_model_info(tmp_path / "models")["version"] == first["model_version"]

    # No labels any more (e.g. a fresh database without backfill): reuse the model
    second = risk.run_refund_risk(db, path, str(tmp_path / "missing.json"), tmp_path / "models")
    assert second["status"] == "success" and not second["trained"]
    assert second["model_version"] == first["model_version"]


def test_run_skips_without_labels_or_model(labelled, tmp_path):
    path = labelled[0]
    db = RecordingDB()
    result = risk.run_refund_risk(db, path, str(tmp_path / "missing.json"), tmp_path / "models")
    assert result["status"] == "skipped"
    assert db.batches == []
