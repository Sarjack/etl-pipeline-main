"""Tests for ETL pipelines."""
import pytest
from datetime import datetime, timedelta
from unittest.mock import Mock
import pandas as pd

from src.pipeline import UserPipeline, TransactionPipeline, RefundPipeline
from src.pipeline.base import BasePipeline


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
        return UserPipeline(db=mock_db)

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
        empty_df = pd.DataFrame()
        start = datetime.now() - timedelta(minutes=5)
        end = datetime.now()

        result = pipeline.transform(empty_df, start, end)

        assert isinstance(result, tuple)
        assert len(result) == 12  # 2 timestamps + 5 sources + 5 prime sources

    def test_transform_aggregates_sources(self, pipeline):
        """Test transform correctly aggregates source data."""
        data = pd.DataFrame([
            {"source": "Email", "is_prime": 1},
            {"source": "Email", "is_prime": 0},
            {"source": "Facebook", "is_prime": 1},
            {"source": "Not Available", "is_prime": 0},
        ])

        start = datetime.now() - timedelta(minutes=5)
        end = datetime.now()

        result = pipeline.transform(data, start, end)

        # Email count should be 2 (index 2 in tuple after timestamps)
        assert result[2] == 2  # Email
        assert result[3] == 1  # Facebook
        assert result[6] == 1  # Organic (Not Available replaced)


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
        ])
        products_path = tmp_path / "products.csv"
        products_df.to_csv(products_path, index=False)

        return TransactionPipeline(db=mock_db, products_table_path=str(products_path))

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
        empty_df = pd.DataFrame()
        start = datetime.now() - timedelta(minutes=10)
        end = datetime.now()

        result = pipeline.transform(empty_df, start, end)

        assert isinstance(result, dict)
        assert "start_time" in result
        assert "end_time" in result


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
        """Test transform validates transaction IDs."""
        data = {
            "transactions": pd.DataFrame([
                {"transaction_id": "T1", "user_id": "U1", "price": 100}
            ]),
            "refunds": pd.DataFrame([
                {"ticket_id": "TK1", "transaction_id": "T1", "transaction_amount": 100, "ticket_raise_time": datetime.now()}
            ]),
            "valid_refund_ids": []
        }

        start = datetime.now()
        end = datetime.now()

        valid, invalid = pipeline.transform(data, start, end)

        assert len(valid) == 1
        assert len(invalid) == 0

    def test_transform_rejects_duplicate_tickets_in_same_batch(self, pipeline):
        """Only the earliest ticket per transaction is accepted within one run."""
        now = datetime.now()
        data = {
            "transactions": pd.DataFrame([
                {"transaction_id": "T1", "user_id": "U1", "price": 100},
                {"transaction_id": "T2", "user_id": "U2", "price": 200},
            ]),
            "refunds": pd.DataFrame([
                {"ticket_id": "TK2", "transaction_id": "T1", "transaction_amount": 100,
                 "ticket_raise_time": now},
                {"ticket_id": "TK1", "transaction_id": "T1", "transaction_amount": 100,
                 "ticket_raise_time": now - timedelta(minutes=2)},
                {"ticket_id": "TK3", "transaction_id": "T2", "transaction_amount": 200,
                 "ticket_raise_time": now},
            ]),
            "valid_refund_ids": []
        }

        valid, invalid = pipeline.transform(data, now, now)

        assert sorted(valid["ticket_id"]) == ["TK1", "TK3"]
        assert list(invalid["ticket_id"]) == ["TK2"]
        assert list(invalid["refund_reject_reason"]) == ["Duplicate Refund Request"]

    def test_transform_skips_tickets_already_decided(self, pipeline):
        """Tickets handled by an earlier run are neither accepted nor rejected again."""
        now = datetime.now()
        data = {
            "transactions": pd.DataFrame([
                {"transaction_id": "T1", "user_id": "U1", "price": 100},
                {"transaction_id": "T2", "user_id": "U2", "price": 200},
            ]),
            "refunds": pd.DataFrame([
                {"ticket_id": "TK1", "transaction_id": "T1", "transaction_amount": 100,
                 "ticket_raise_time": now},  # accepted in an earlier run
                {"ticket_id": "TK9", "transaction_id": "BAD", "transaction_amount": 5,
                 "ticket_raise_time": now},  # rejected in an earlier run
                {"ticket_id": "TK2", "transaction_id": "T2", "transaction_amount": 200,
                 "ticket_raise_time": now},  # new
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

        def fake_query(query, **kwargs):
            if "FROM valid_refund" in query:
                return [{"ticket_id": "TK1", "transaction_id": "T1"}]
            return []
        mock_db.execute_query.side_effect = fake_query

        end = datetime.now()
        result = pipeline.extract(end - timedelta(minutes=10), end)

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


class TestBasePipeline:
    """Tests for BasePipeline abstract class."""

    def test_cannot_instantiate_directly(self):
        """Test that BasePipeline cannot be instantiated directly."""
        with pytest.raises(TypeError):
            BasePipeline("test")


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
