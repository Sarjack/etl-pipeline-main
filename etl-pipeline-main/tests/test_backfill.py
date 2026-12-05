"""Tests for the historical backfill generator and its planted patterns."""
from datetime import datetime

import pandas as pd
import pytest

from src.data_generator.backfill import build_backfill, write_backfill

END = datetime(2026, 12, 5, 22, 0)


@pytest.fixture(scope="module")
def products():
    return pd.read_csv("dataset/product_table.csv")


@pytest.fixture(scope="module")
def data(products):
    return build_backfill(products, days=60, seed=7, end=END)


@pytest.fixture(scope="module")
def frames(data, products):
    users = pd.DataFrame(data.users, columns=["user_id", "email", "name", "source", "is_prime", "time"])
    txns = pd.DataFrame(data.transactions, columns=["transaction_id", "user_id", "product_id", "time", "price"])
    tickets = pd.DataFrame(data.tickets, columns=["ticket_id", "name", "transaction_id", "amount", "time"])
    catalogue = products.assign(brand=products["product_name"].str.split().str[0])
    txns = txns.merge(catalogue[["product_id", "brand", "product_price"]], on="product_id")
    txns["date"] = txns["time"].dt.date.astype(str)
    users["date"] = users["time"].dt.date.astype(str)
    return users, txns, tickets


def test_same_seed_same_data(products, data):
    again = build_backfill(products, days=60, seed=7, end=END)
    assert again.users == data.users
    assert again.transactions == data.transactions
    assert again.tickets == data.tickets


def test_rows_fit_schema_and_time_range(frames):
    users, txns, tickets = frames
    assert users["email"].str.len().max() <= 40
    assert users["name"].str.len().max() <= 20
    assert tickets["ticket_id"].str.len().max() <= 50
    assert tickets["transaction_id"].str.len().max() <= 50
    for frame in (users, txns, tickets):
        assert (frame["time"] < END).all()


def test_purchases_happen_after_signup(frames):
    users, txns, _ = frames
    joined = txns.merge(users[["user_id", "time"]], on="user_id", suffixes=("", "_signup"))
    assert len(joined) == len(txns)
    assert (joined["time"] > joined["time_signup"]).all()


def test_channel_quality(frames):
    users, _, _ = frames
    prime_rate = users.groupby("source")["is_prime"].mean()
    assert prime_rate["Email"] > 0.45
    assert prime_rate["Instagram"] < 0.15
    assert users["source"].value_counts().idxmax() == "Instagram"


def test_weekend_purchases_higher(frames):
    _, txns, _ = frames
    daily = txns.groupby(txns["time"].dt.normalize()).size()
    recent = daily[daily.index >= daily.index.max() - pd.Timedelta(days=27)]
    weekend = recent[recent.index.dayofweek >= 5].mean()
    weekday = recent[recent.index.dayofweek < 5].mean()
    assert weekend / weekday > 1.25


def test_samsung_promotion(data, frames):
    _, txns, _ = frames
    promo_dates = data.manifest["patterns"]["promotion"]["dates"]
    assert len(promo_dates) == 7
    samsung = txns[txns["brand"] == "Samsung"]
    in_promo = samsung["date"].isin(promo_dates)
    before = samsung["date"].between("2000-01-01", min(promo_dates), inclusive="left")
    week_before = samsung[before]["date"].sort_values().unique()[-7:]
    assert in_promo.sum() / 7 > 2.5 * (samsung["date"].isin(week_before).sum() / 7)
    ratio = samsung[in_promo]["price"] / samsung[in_promo]["product_price"]
    assert ratio.round(2).eq(0.85).all()


def test_facebook_tracking_outage(data, frames):
    users, _, _ = frames
    outage_dates = data.manifest["patterns"]["tracking_outage"]["dates"]
    assert len(outage_dates) == 2
    on_outage = users[users["date"].isin(outage_dates)]
    assert (on_outage["source"] == "Facebook").sum() == 0
    assert (on_outage["source"] == "Not Available").mean() > 0.15


def test_refund_abusers_stand_out(data, frames):
    _, txns, tickets = frames
    abusers = set(data.manifest["refund_abuser_user_ids"])
    assert abusers
    txns = txns.assign(abuser=txns["user_id"].isin(abusers),
                       refunded=txns["transaction_id"].isin(tickets["transaction_id"]))
    assert txns[txns["abuser"]]["refunded"].mean() > 0.4
    assert txns[~txns["abuser"]]["refunded"].mean() < 0.06

    linked = tickets.merge(txns[["transaction_id", "abuser", "price"]], on="transaction_id")
    assert (linked["amount"] > linked["price"]).any()             # inflated claims exist
    assert not linked[~linked["abuser"]]["amount"].gt(linked["price"]).any()  # only abusers inflate
    assert tickets["transaction_id"].duplicated().any()             # duplicate tickets exist
    assert (~tickets["transaction_id"].isin(txns["transaction_id"])).any()  # mistyped IDs exist


def test_write_refuses_non_empty_tables(data):
    class FakeDB:
        def execute_query(self, query, **kwargs):
            return {"users": 3, "transactions": 0, "tickets": 0}

        def execute_many(self, query, rows):
            raise AssertionError("must not write")

    with pytest.raises(RuntimeError, match="not empty"):
        write_backfill(FakeDB(), data)
