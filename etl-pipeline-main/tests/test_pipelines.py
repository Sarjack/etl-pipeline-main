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


class TestBasePipeline:
    """Tests for BasePipeline abstract class."""

    def test_cannot_instantiate_directly(self):
        """Test that BasePipeline cannot be instantiated directly."""
        with pytest.raises(TypeError):
            BasePipeline("test")


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
