"""Refund risk model: scores each refund ticket for abuse risk, with reasons.

Training data is marts.ml_refund_features in the DuckDB warehouse: one row per
ticket, with customer history counted only up to the moment the ticket was
raised. A logistic regression is used on purpose: every score splits into
per-feature contributions, which become the plain-English reasons shown to
whoever reviews the refund.

Labels: a real shop learns which refunds were abuse later (investigations,
chargebacks). Here the backfill manifest's list of planted refund abusers
stands in for that: a ticket is labelled abusive if its customer is one of
them. Metrics on this synthetic data are optimistic; see the README.
"""
import json
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Set

import duckdb
import joblib
import numpy as np
import pandas as pd
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, precision_score, recall_score, roc_auc_score
from sklearn.model_selection import GroupShuffleSplit
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from src.config.settings import BACKFILL_MANIFEST, config

# Known when the ticket is raised. Deliberately excluded: the rule's decision,
# user_id (the model must learn behaviour, not identities) and anything that
# happens after the ticket.
FEATURES = [
    "hours_since_purchase",
    "claim_ratio",
    "is_repeat_ticket",
    "prior_purchases",
    "prior_refund_tickets",
    "prior_refund_rate",
    "prior_inflated_claims",
    "prior_repeat_tickets",
    "prior_median_hours_to_refund",
    "customer_tenure_days",
    "is_prime",
]

HIGH_RISK = 0.7
MEDIUM_RISK = 0.4
# A feature must push the score up by at least this much (log-odds) to be a reason
MIN_REASON_CONTRIBUTION = 0.3
MAX_REASONS = 3
TEST_SHARE = 0.25


def default_model_dir() -> Path:
    return Path(config.warehouse.path).parent / "models"


# --- Data ---------------------------------------------------------------------

def load_features(warehouse_path: str) -> pd.DataFrame:
    """Tickets with a matching purchase, oldest first.

    Tickets whose transaction ID matches no purchase are left out: the refund
    pipeline already rejects them and there is nothing to score.
    """
    # Not read_only: dbt run in-process (CLI, tests) keeps a default connection
    # open, and DuckDB refuses a second one with a different configuration
    with duckdb.connect(warehouse_path) as con:
        frame = con.execute(
            "select * from marts.ml_refund_features where transaction_found "
            "order by raised_at, ticket_id"
        ).df()
    return frame.reset_index(drop=True)


def load_labels(manifest_path: str = BACKFILL_MANIFEST) -> Optional[Set[str]]:
    """User IDs of known refund abusers, or None if there is no manifest."""
    path = Path(manifest_path)
    if not path.exists():
        return None
    return set(json.loads(path.read_text(encoding="utf-8"))["refund_abuser_user_ids"])


def label(frame: pd.DataFrame, abusers: Set[str]) -> pd.Series:
    return frame["user_id"].isin(abusers).astype(int)


def feature_matrix(frame: pd.DataFrame) -> pd.DataFrame:
    """Model inputs as floats (booleans become 0/1); missing values stay NaN."""
    return pd.DataFrame(
        {name: [np.nan if pd.isna(v) else float(v) for v in frame[name]] for name in FEATURES},
        index=frame.index,
    )


# --- Model --------------------------------------------------------------------

def build_model() -> Pipeline:
    return Pipeline([
        ("impute", SimpleImputer(strategy="median")),
        ("scale", StandardScaler()),
        ("model", LogisticRegression(max_iter=2000, class_weight="balanced")),
    ])


def _classification_metrics(y_true, scores) -> Dict[str, Optional[float]]:
    flagged = scores >= 0.5
    both_classes = len(set(y_true)) == 2
    return {
        "auc": round(float(roc_auc_score(y_true, scores)), 3) if both_classes else None,
        "average_precision": round(float(average_precision_score(y_true, scores)), 3) if both_classes else None,
        "precision": round(float(precision_score(y_true, flagged, zero_division=0)), 3),
        "recall": round(float(recall_score(y_true, flagged, zero_division=0)), 3),
    }


def evaluate(frame: pd.DataFrame, y: pd.Series) -> Dict:
    """Score the approach on data the model has not seen, two ways.

    newer_tickets: train on the oldest 75% of tickets, test on the newest 25%
        (how the model is used: past tickets predict future ones).
    new_customers: hold out 25% of customers entirely, so the test cannot be
        passed by recognising customers seen in training.
    The current rule (decision == rejected) is measured on the same newer
    tickets for comparison.
    """
    X = feature_matrix(frame)
    cut = int(len(frame) * (1 - TEST_SHARE))
    result = {"tickets": int(len(frame)), "abusive_share": round(float(y.mean()), 3)}

    model = build_model().fit(X.iloc[:cut], y.iloc[:cut])
    test_y = y.iloc[cut:]
    test_scores = model.predict_proba(X.iloc[cut:])[:, 1]
    rule_flagged = (frame["decision"].iloc[cut:] == "rejected").to_numpy()
    abusive = test_y.to_numpy() == 1
    result["newer_tickets"] = {
        "test_tickets": int(len(test_y)),
        "test_from": str(frame["raised_at"].iloc[cut]),
        "model": _classification_metrics(test_y, test_scores),
        "rule": {
            "precision": round(float(precision_score(test_y, rule_flagged, zero_division=0)), 3),
            "recall": round(float(recall_score(test_y, rule_flagged, zero_division=0)), 3),
        },
        # Abusive tickets the rule let through, and how many of those the model flags
        "abusive_accepted_by_rule": int((abusive & ~rule_flagged).sum()),
        "of_which_model_flags": int((abusive & ~rule_flagged & (test_scores >= 0.5)).sum()),
    }

    groups = frame["user_id"]
    train_idx, test_idx = next(GroupShuffleSplit(n_splits=1, test_size=TEST_SHARE, random_state=0)
                               .split(X, y, groups))
    model = build_model().fit(X.iloc[train_idx], y.iloc[train_idx])
    result["new_customers"] = {
        "test_tickets": int(len(test_idx)),
        "model": _classification_metrics(y.iloc[test_idx], model.predict_proba(X.iloc[test_idx])[:, 1]),
    }
    return result


def train(frame: pd.DataFrame, y: pd.Series) -> Pipeline:
    """Fit the production model on every labelled ticket."""
    return build_model().fit(feature_matrix(frame), y)


# --- Scoring and reasons --------------------------------------------------------

def _count(n: float, noun: str) -> str:
    n = int(n)
    return f"{n} {noun}" if n == 1 else f"{n} {noun}s"


def _hours(value: float) -> str:
    return f"{value * 60:.0f} min" if value < 1 else f"{value:.1f} h"


def _reason(feature: str, row: pd.Series) -> Optional[str]:
    """Plain-English reason for a feature that raised this ticket's risk."""
    value = row[feature]
    if feature == "hours_since_purchase":
        return f"refund asked {_hours(value)} after purchase"
    if feature == "claim_ratio":
        return f"claims {value:.0%} of the price paid" if value > 1 else None
    if feature == "is_repeat_ticket":
        return "another ticket was already raised for this purchase" if value else None
    if feature in ("prior_refund_tickets", "prior_refund_rate"):
        tickets, purchases = row["prior_refund_tickets"], row["prior_purchases"]
        return (f"{_count(tickets, 'earlier refund request')} on {_count(purchases, 'purchase')}"
                if tickets else None)
    if feature == "prior_inflated_claims":
        return f"{_count(value, 'earlier claim')} above the price paid" if value else None
    if feature == "prior_repeat_tickets":
        return _count(value, "earlier duplicate ticket") if value else None
    if feature == "prior_median_hours_to_refund":
        return f"earlier refunds came {_hours(value)} after purchase (median)" if pd.notna(value) else None
    if feature == "customer_tenure_days":
        return f"customer for only {_count(value, 'day')}" if pd.notna(value) else None
    if feature == "is_prime":
        return "not a Prime member" if value == 0 else None
    if feature == "prior_purchases":
        return f"only {_count(value, 'earlier purchase')}" if pd.notna(value) else None
    return None


def explain(model: Pipeline, frame: pd.DataFrame) -> List[List[str]]:
    """Up to MAX_REASONS reasons per ticket, strongest first."""
    X = feature_matrix(frame)
    scaled = model[:-1].transform(X)
    contributions = scaled * model[-1].coef_[0]
    reasons = []
    for i, (_, row) in enumerate(X.iterrows()):
        texts = []
        for j in np.argsort(-contributions[i]):
            if contributions[i, j] < MIN_REASON_CONTRIBUTION or len(texts) == MAX_REASONS:
                break
            text = _reason(FEATURES[j], row)
            if text and text not in texts:
                texts.append(text)
        reasons.append(texts)
    return reasons


def risk_level(score: float) -> str:
    return "high" if score >= HIGH_RISK else "medium" if score >= MEDIUM_RISK else "low"


def score(model: Pipeline, frame: pd.DataFrame) -> pd.DataFrame:
    if frame.empty:
        return frame.assign(risk_score=[], risk_level=[], reasons=[])
    scores = model.predict_proba(feature_matrix(frame))[:, 1]
    return pd.DataFrame({
        "ticket_id": frame["ticket_id"],
        "transaction_id": frame["transaction_id"],
        "user_id": frame["user_id"],
        "raised_at": frame["raised_at"],
        "claimed_amount": frame["claimed_amount"],
        "price": frame["price"],
        "risk_score": scores.round(4),
        "risk_level": [risk_level(s) for s in scores],
        "reasons": explain(model, frame),
        "rule_decision": frame["decision"],
    })


# --- Persistence ------------------------------------------------------------------

def save_model(model: Pipeline, metrics: Dict, model_dir: Path) -> Dict:
    model_dir.mkdir(parents=True, exist_ok=True)
    info = {
        "version": datetime.now().strftime("%Y%m%d-%H%M%S"),
        "trained_at": datetime.now().replace(microsecond=0).isoformat(),
        "features": FEATURES,
        "coefficients": dict(zip(FEATURES, np.round(model[-1].coef_[0], 3).tolist())),
        "thresholds": {"high": HIGH_RISK, "medium": MEDIUM_RISK},
        "evaluation": metrics,
    }
    joblib.dump({"model": model, "info": info}, model_dir / "refund_risk.joblib")
    (model_dir / "refund_risk.json").write_text(json.dumps(info, indent=2), encoding="utf-8")
    return info


def load_model(model_dir: Path):
    path = model_dir / "refund_risk.joblib"
    if not path.exists():
        return None, None
    saved = joblib.load(path)
    return saved["model"], saved["info"]


def load_model_info(model_dir: Optional[Path] = None) -> Optional[Dict]:
    path = (model_dir or default_model_dir()) / "refund_risk.json"
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None


UPSERT_SCORE = """
    INSERT INTO refund_risk_score
        (ticket_id, transaction_id, user_id, raised_at, claimed_amount, price,
         risk_score, risk_level, reasons, rule_decision, model_version)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON DUPLICATE KEY UPDATE
        transaction_id = VALUES(transaction_id), user_id = VALUES(user_id),
        raised_at = VALUES(raised_at), claimed_amount = VALUES(claimed_amount),
        price = VALUES(price), risk_score = VALUES(risk_score),
        risk_level = VALUES(risk_level), reasons = VALUES(reasons),
        rule_decision = VALUES(rule_decision), model_version = VALUES(model_version)
"""


def write_scores(db, scores: pd.DataFrame, model_version: str, chunk_size: int = 1000) -> int:
    """Upsert scores into MySQL, where the API and dashboard read them."""
    def clean(value):
        return None if pd.isna(value) else value

    rows = [
        (r.ticket_id, r.transaction_id, r.user_id, pd.Timestamp(r.raised_at).to_pydatetime(),
         clean(r.claimed_amount), clean(r.price), float(r.risk_score), r.risk_level,
         json.dumps(r.reasons), r.rule_decision, model_version)
        for r in scores.itertuples(index=False)
    ]
    for start in range(0, len(rows), chunk_size):
        db.execute_many(UPSERT_SCORE, rows[start:start + chunk_size])
    return len(rows)


# --- Entry point ------------------------------------------------------------------

def run_refund_risk(
    db,
    warehouse_path: Optional[str] = None,
    manifest_path: str = BACKFILL_MANIFEST,
    model_dir: Optional[Path] = None,
    retrain: bool = True,
) -> Dict:
    """Train (if labels exist), evaluate, then score every ticket into MySQL.

    Without labels the last saved model is reused; without either, nothing
    is scored and status is "skipped".
    """
    warehouse_path = warehouse_path or config.warehouse.path
    model_dir = model_dir or default_model_dir()
    frame = load_features(warehouse_path)
    abusers = load_labels(manifest_path) if retrain else None

    if abusers is not None and len(frame) and label(frame, abusers).nunique() == 2:
        y = label(frame, abusers)
        metrics = evaluate(frame, y)
        model = train(frame, y)
        info = save_model(model, metrics, model_dir)
        trained = True
    else:
        model, info = load_model(model_dir)
        trained = False
        if model is None:
            return {"status": "skipped", "reason": "no labels (run backfill) and no saved model",
                    "scored": 0}

    scores = score(model, frame)
    written = write_scores(db, scores, info["version"])
    return {
        "status": "success",
        "trained": trained,
        "model_version": info["version"],
        "evaluation": info["evaluation"],
        "scored": written,
        "high_risk": int((scores["risk_level"] == "high").sum()),
        "high_risk_accepted": int(((scores["risk_level"] == "high")
                                   & (scores["rule_decision"] == "accepted")).sum()),
        "scores": scores,
    }
