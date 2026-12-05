"""Shared test helpers: generated history served as if it came from MySQL."""
from datetime import datetime

END = datetime(2026, 12, 5, 22, 0)


def rows_as_dicts(rows, columns):
    return [dict(zip(columns, row)) for row in rows]


def fake_mysql(data=None):
    """fetch_rows stand-in that serves backfill rows for the shop tables."""
    def fetch(query):
        if data is None:
            return []
        if "FROM users" in query:
            return rows_as_dicts(data.users, ["user_id", "user_email", "user_name", "source", "is_prime", "signup_time"])
        if "FROM `transaction`" in query:
            return rows_as_dicts(data.transactions, ["transaction_id", "user_id", "product_id", "transaction_time", "price"])
        if "FROM refund_detail" in query:
            return rows_as_dicts(data.tickets, ["ticket_id", "user_name", "transaction_id", "transaction_amount", "ticket_raise_time"])
        return []
    return fetch


class RecordingDB:
    """DatabaseConnection stand-in: serves shop rows, records batch writes."""

    def __init__(self, data=None):
        self._fetch = fake_mysql(data)
        self.batches = []

    def initialize_pool(self):
        pass

    def execute_query(self, query, params=None, fetch=False, fetch_all=True):
        return self._fetch(query) if fetch else None

    def execute_many(self, query, params_list):
        self.batches.append((query, list(params_list)))
        return len(params_list)

    def rows_written(self, table):
        return [row for query, rows in self.batches if table in query for row in rows]
