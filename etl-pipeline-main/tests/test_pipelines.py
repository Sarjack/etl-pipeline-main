"""Tests for ETL pipelines."""
import pytest
from datetime import datetime, timedelta
from unittest.mock import Mock
import pandas as pd

from src.pipeline import UserPipeline, TransactionPipeline, RefundPipeline
from src.pipeline.base import BasePipeline
from src.pipeline.state import floor_to_bucket


class FakeDB:
    """Minimal stand-in for DatabaseConnection that records writes."""

    def __init__(self, watermark=None, earliest=None, rows=None):
        self.watermark = watermark
        self.earliest = earliest
        self.rows = rows or []
        self.queries = []
        self.many = []

    def execute_query(self, query, params=None, fetch=False, fetch_all=True):
        self.queries.append((query, params))
        if "FROM pipeline_watermark" in query:
            return {"last_processed_at": self.watermark} if self.watermark else None
        if "INSERT INTO pipeline_watermark" in query:
            self.watermark = params[1]
            return None
        if "MIN(" in query:
            return {"earliest": self.earliest}
        if fetch:
            return self.rows if fetch_all else (self.rows[0] if self.rows else None)
        return None

    def execute_many(self, query, params_list):
        self.many.append((query, params_list))
        return len(params_list)


@pytest.fixture(autouse=True)
def skip_schema_setup(monkeypatch):
    """Table creation is exercised against a real database, not in unit tests."""
    monkeypatch.setattr("src.pipeline.base.ensure_schema", lambda db: None)


class TestBuckets:
    def test_floor_to_bucket(self):
        assert floor_to_bucket(datetime(2026, 12, 5, 10, 14, 59), 15) == datetime(2026, 12, 5, 10, 0)
        assert floor_to_bucket(datetime(2026, 12, 5, 10, 15, 0), 15) == datetime(2026, 12, 5, 10, 15)
        assert floor_to_bucket(datetime(2026, 12, 5, 10, 59), 60) == datetime(2026, 12, 5, 10, 0)


class TestUserPipeline:
    """Tests for UserPipeline."""

    @pytest.fixture
    def mock_db(self):
        """Create mock database connection."""
        mock = Mock()
        mock.execute_query = Mock(return_value=[])
        return mock

    @pytest.fixture
    def pipeline(self, mock_db):
        """Create pipeline instance with mock database."""
        return UserPipeline(db=mock_db, bucket_minutes=15)

    def test_extract_returns_dataframe(self, pipeline, mock_db):
        """Test extract returns a DataFrame."""
        mock_db.execute_query.return_value = [
            {"user_id": "1", "user_email": "test@test.com", "user_name": "Test", "source": "Email", "is_prime": 1, "signup_time": datetime.now()}
        ]

        start = datetime.now() - timedelta(minutes=5)
        end = datetime.now()

        result = pipeline.extract(start, end)

        assert isinstance(result, pd.DataFrame)
        assert len(result) == 1

    def test_transform_handles_empty_data(self, pipeline):
        """Test transform handles empty DataFrame."""
        result = pipeline.transform(pd.DataFrame(), datetime.now(), datetime.now())

        assert isinstance(result, pd.DataFrame)
        assert result.empty

    def test_transform_counts_per_bucket_and_source(self, pipeline):
        """Signups are counted per 15-minute bucket and source; unknown source is Organic."""
        t = datetime(2026, 12, 5, 10, 0)
        data = pd.DataFrame([
            {"user_id": "1", "source": "Email", "is_prime": 1, "signup_time": t + timedelta(minutes=1)},
            {"user_id": "2", "source": "Email", "is_prime": 0, "signup_time": t + timedelta(minutes=14)},
            {"user_id": "3", "source": "Not Available", "is_prime": 0, "signup_time": t + timedelta(minutes=5)},
            {"user_id": "4", "source": "Email", "is_prime": 1, "signup_time": t + timedelta(minutes=20)},
        ])

        result = pipeline.transform(data, t, t + timedelta(minutes=30))
        rows = {(r.bucket_start.to_pydatetime(), r.source): (r.signups, r.prime_signups)
                for r in result.itertuples()}

        assert rows == {
            (t, "Email"): (2, 1),
            (t, "Organic"): (1, 0),
            (t + timedelta(minutes=15), "Email"): (1, 1),
        }

    def test_load_upserts(self):
        """Loading the same bucket twice overwrites instead of duplicating."""
        db = FakeDB()
        pipeline = UserPipeline(db=db, bucket_minutes=15)
        t = datetime(2026, 12, 5, 10, 0)
        metrics = pipeline.transform(
            pd.DataFrame([{"user_id": "1", "source": "Email", "is_prime": 1, "signup_time": t}]), t, t
        )

        assert pipeline.load(metrics) == 1
        query, records = db.many[0]
        assert "ON DUPLICATE KEY UPDATE" in query
        assert records == [(t, t + timedelta(minutes=15), "Email", 1, 1)]


class TestTransactionPipeline:
    """Tests for TransactionPipeline."""

    @pytest.fixture
    def mock_db(self):
        """Create mock database connection."""
        mock = Mock()
        mock.execute_query = Mock(return_value=[])
        return mock

    @pytest.fixture
    def pipeline(self, mock_db, tmp_path):
        """Create pipeline instance with mock database and temp products file."""
        # Create temp products CSV
        products_df = pd.DataFrame([
            {"product_id": "P1", "product_name": "LG Product1", "product_category": "Air Conditioner", "product_price": 10000},
            {"product_id": "P2", "product_name": "Samsung Product2", "product_category": "Microwave", "product_price": 5000},
            {"product_id": "P3", "product_name": "Bosch Product3", "product_category": "Dishwasher", "product_price": 30000},
        ])
        products_path = tmp_path / "products.csv"
        products_df.to_csv(products_path, index=False)

        return TransactionPipeline(db=mock_db, products_table_path=str(products_path), bucket_minutes=15)

    def test_extract_returns_dataframe(self, pipeline, mock_db):
        """Test extract returns a DataFrame."""
        mock_db.execute_query.return_value = [
            {"transaction_id": "T1", "user_id": "U1", "product_id": "P1", "transaction_time": datetime.now(), "price": 10000}
        ]

        start = datetime.now() - timedelta(minutes=10)
        end = datetime.now()

        result = pipeline.extract(start, end)

        assert isinstance(result, pd.DataFrame)
        mock_db.execute_query.assert_called_once()

    def test_transform_handles_empty_data(self, pipeline):
        """Test transform handles empty DataFrame."""
        result = pipeline.transform(pd.DataFrame(), datetime.now(), datetime.now())

        assert isinstance(result, pd.DataFrame)
        assert result.empty

    def test_transform_long_format_by_category_and_brand(self, pipeline):
        """Units and revenue per bucket as rows; new brands and unknown products need no schema change."""
        t = datetime(2026, 12, 5, 10, 0)
        data = pd.DataFrame([
            {"transaction_id": "T1", "product_id": "P1", "transaction_time": t, "price": 10000},
            {"transaction_id": "T2", "product_id": "P1", "transaction_time": t + timedelta(minutes=3), "price": 10000},
            {"transaction_id": "T3", "product_id": "P3", "transaction_time": t + timedelta(minutes=4), "price": 30000},
            {"transaction_id": "T4", "product_id": "P404", "transaction_time": t + timedelta(minutes=5), "price": 700},
        ])

        result = pipeline.transform(data, t, t + timedelta(minutes=15))
        rows = {(r.dimension, r.dimension_value): (r.units, r.revenue) for r in result.itertuples()}

        assert rows == {
            ("category", "Air Conditioner"): (2, 20000),
            ("category", "Dishwasher"): (1, 30000),
            ("category", "Unknown"): (1, 700),
            ("brand", "LG"): (2, 20000),
            ("brand", "Bosch"): (1, 30000),
            ("brand", "Unknown"): (1, 700),
        }
        assert set(result["bucket_start"]) == {pd.Timestamp(t)}


class TestRefundPipeline:
    """Tests for RefundPipeline."""

    @pytest.fixture
    def mock_db(self):
        """Create mock database connection."""
        mock = Mock()
        mock.execute_query = Mock(return_value=[])
        mock.execute_many = Mock(return_value=0)
        return mock

    @pytest.fixture
    def pipeline(self, mock_db, tmp_path):
        """Create pipeline instance."""
        invalid_path = tmp_path / "invalid.csv"
        return RefundPipeline(db=mock_db, invalid_refund_path=str(invalid_path))

    @staticmethod
    def txn(tid, user, price, when):
        return {"transaction_id": tid, "user_id": user, "price": price, "transaction_time": when}

    @staticmethod
    def ticket(ticket_id, tid, amount, when):
        return {"ticket_id": ticket_id, "user_name": "X", "transaction_id": tid,
                "transaction_amount": amount, "ticket_raise_time": when}

    def test_extract_returns_dict(self, pipeline, mock_db):
        """Test extract returns a dictionary with required keys."""
        mock_db.execute_query.return_value = []

        start = datetime.now()
        end = datetime.now()

        result = pipeline.extract(start, end)

        assert isinstance(result, dict)
        assert "transactions" in result
        assert "refunds" in result
        assert "valid_refund_ids" in result

    def test_transform_validates_transactions(self, pipeline):
        """A ticket for an existing, recent transaction is accepted."""
        now = datetime.now()
        data = {
            "transactions": pd.DataFrame([self.txn("T1", "U1", 100, now - timedelta(hours=1))]),
            "refunds": pd.DataFrame([self.ticket("TK1", "T1", 100, now)]),
            "valid_refund_ids": []
        }

        valid, invalid = pipeline.transform(data, now, now)

        assert len(valid) == 1
        assert len(invalid) == 0

    def test_48_hour_rule_uses_ticket_time(self, pipeline):
        """The 48h limit is measured from the purchase to the ticket, not to now."""
        now = datetime.now()
        week_ago = now - timedelta(days=7)
        data = {
            "transactions": pd.DataFrame([
                self.txn("OLD_OK", "U1", 100, week_ago - timedelta(hours=10)),
                self.txn("TOO_LATE", "U2", 200, now - timedelta(days=3)),
            ]),
            "refunds": pd.DataFrame([
                self.ticket("TK1", "OLD_OK", 100, week_ago),   # raised 10h after purchase
                self.ticket("TK2", "TOO_LATE", 200, now),      # raised 3 days after purchase
                self.ticket("TK3", "MISSING", 50, now),        # no such transaction
            ]),
            "valid_refund_ids": []
        }

        valid, invalid = pipeline.transform(data, now, now)

        assert list(valid["ticket_id"]) == ["TK1"]
        assert sorted(invalid["ticket_id"]) == ["TK2", "TK3"]
        assert set(invalid["refund_reject_reason"]) == {"Invalid Transaction ID or Transaction ID expired"}
        assert list(invalid.columns) == [
            "ticket_id", "user_name", "transaction_id", "transaction_amount",
            "ticket_raise_time", "refund_reject_reason"
        ]

    def test_transform_rejects_duplicate_tickets_in_same_batch(self, pipeline):
        """Only the earliest ticket per transaction is accepted within one run."""
        now = datetime.now()
        bought = now - timedelta(hours=1)
        data = {
            "transactions": pd.DataFrame([
                self.txn("T1", "U1", 100, bought),
                self.txn("T2", "U2", 200, bought),
            ]),
            "refunds": pd.DataFrame([
                self.ticket("TK2", "T1", 100, now),
                self.ticket("TK1", "T1", 100, now - timedelta(minutes=2)),
                self.ticket("TK3", "T2", 200, now),
            ]),
            "valid_refund_ids": []
        }

        valid, invalid = pipeline.transform(data, now, now)

        assert sorted(valid["ticket_id"]) == ["TK1", "TK3"]
        assert list(invalid["ticket_id"]) == ["TK2"]
        assert list(invalid["refund_reject_reason"]) == ["Duplicate Refund Request"]

    def test_transform_rejects_already_refunded_transaction(self, pipeline):
        """A new ticket for a transaction refunded in an earlier run is rejected."""
        now = datetime.now()
        data = {
            "transactions": pd.DataFrame([self.txn("T1", "U1", 100, now - timedelta(hours=1))]),
            "refunds": pd.DataFrame([self.ticket("TK5", "T1", 100, now)]),
            "valid_refund_ids": ["T1"]
        }

        valid, invalid = pipeline.transform(data, now, now)

        assert valid.empty
        assert list(invalid["refund_reject_reason"]) == ["Refund Already Processed"]

    def test_transform_skips_tickets_already_decided(self, pipeline):
        """Tickets handled by an earlier run are neither accepted nor rejected again."""
        now = datetime.now()
        bought = now - timedelta(hours=1)
        data = {
            "transactions": pd.DataFrame([
                self.txn("T1", "U1", 100, bought),
                self.txn("T2", "U2", 200, bought),
            ]),
            "refunds": pd.DataFrame([
                self.ticket("TK1", "T1", 100, now),    # accepted in an earlier run
                self.ticket("TK9", "BAD", 5, now),     # rejected in an earlier run
                self.ticket("TK2", "T2", 200, now),    # new
            ]),
            "valid_refund_ids": ["T1"],
            "processed_ticket_ids": {"TK1", "TK9"},
        }

        valid, invalid = pipeline.transform(data, now, now)

        assert list(valid["ticket_id"]) == ["TK2"]
        assert invalid.empty

    def test_extract_collects_processed_ticket_ids(self, pipeline, mock_db):
        """Accepted tickets come from valid_refund, rejected ones from the CSV."""
        pd.DataFrame([
            {"ticket_id": "TK9", "transaction_id": "BAD", "refund_reject_reason": "x"}
        ]).to_csv(pipeline._invalid_refund_path, index=False)
        now = datetime.now()

        def fake_query(query, **kwargs):
            if "FROM refund_detail" in query:
                return [self.ticket("TK1", "T1", 100, now)]
            if "FROM valid_refund" in query:
                assert kwargs["params"] == ("T1",)
                return [{"ticket_id": "TK1", "transaction_id": "T1"}]
            return []
        mock_db.execute_query.side_effect = fake_query

        result = pipeline.extract(now - timedelta(minutes=10), now)

        assert result["processed_ticket_ids"] == {"TK1", "TK9"}
        assert result["valid_refund_ids"] == ["T1"]

    def test_extract_uses_given_refund_window(self, pipeline, mock_db):
        """Refund requests are queried for exactly [start_time, end_time]."""
        end = datetime.now()
        start = end - timedelta(minutes=10)

        pipeline.extract(start, end)

        refund_call = next(
            c for c in mock_db.execute_query.call_args_list if "refund_detail" in c.args[0]
        )
        assert refund_call.kwargs["params"] == (start, end)

    def test_watermark_is_latest_ticket_time(self, pipeline, mock_db):
        now = datetime.now().replace(microsecond=0)
        mock_db.execute_query.side_effect = lambda q, **k: (
            [self.ticket("A", "T1", 1, now - timedelta(minutes=5)), self.ticket("B", "T2", 1, now)]
            if "FROM refund_detail" in q else []
        )

        pipeline.extract(now - timedelta(hours=1), now)

        assert pipeline.next_watermark(None, None, None) == now

    def test_load_is_idempotent(self, pipeline, mock_db):
        """Inserting an already accepted ticket again is a no-op, not a second refund."""
        now = datetime.now()
        valid = pd.DataFrame([{**self.ticket("TK1", "T1", 100, now), "user_id": "U1", "price": 100}])

        pipeline.load((valid, pd.DataFrame()))

        query = mock_db.execute_many.call_args.args[0]
        assert "ON DUPLICATE KEY UPDATE" in query


class TestIncrementalRuns:
    """Watermark handling in BasePipeline.run."""

    def test_first_run_starts_at_oldest_record(self):
        earliest = datetime(2026, 11, 1, 9, 7)
        db = FakeDB(earliest=earliest)
        result = UserPipeline(db=db, bucket_minutes=15).run()

        assert result["status"] == "success"
        assert result["window_start"] == str(datetime(2026, 11, 1, 9, 0))
        assert db.watermark == floor_to_bucket(datetime.now(), 15)

    def test_next_run_continues_from_watermark(self):
        watermark = floor_to_bucket(datetime.now(), 15) - timedelta(minutes=30)
        db = FakeDB(watermark=watermark, earliest=datetime(2020, 1, 1))
        result = UserPipeline(db=db, bucket_minutes=15).run()

        assert result["window_start"] == str(watermark)
        user_query_params = next(p for q, p in db.queries if "FROM users" in q)
        assert user_query_params[0] == watermark

    def test_full_refresh_ignores_watermark(self):
        db = FakeDB(watermark=datetime.now(), earliest=datetime(2026, 1, 1, 0, 5))
        result = UserPipeline(db=db, bucket_minutes=15).run(full_refresh=True)

        assert result["window_start"] == str(datetime(2026, 1, 1, 0, 0))

    def test_time_range_does_not_move_watermark_backwards(self):
        future = datetime.now() + timedelta(days=1)
        db = FakeDB(watermark=future)
        UserPipeline(db=db, bucket_minutes=15).run(time_range_minutes=60)

        assert db.watermark == future

    def test_failed_run_keeps_watermark(self):
        watermark = datetime(2026, 12, 1)
        db = FakeDB(watermark=watermark)
        db.rows = [{"user_id": "1", "source": "Email", "is_prime": 1, "signup_time": datetime.now()}]
        db.execute_many = Mock(side_effect=RuntimeError("db down"))

        result = UserPipeline(db=db, bucket_minutes=15).run()

        assert result["status"] == "failed"
        assert db.watermark == watermark


class TestBasePipeline:
    """Tests for BasePipeline abstract class."""

    def test_cannot_instantiate_directly(self):
        """Test that BasePipeline cannot be instantiated directly."""
        with pytest.raises(TypeError):
            BasePipeline("test")


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
