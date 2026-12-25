import pytest

from stocklib import api


class Response:
    def __init__(self, body):
        self.body = body

    def raise_for_status(self):
        pass

    def json(self):
        return self.body


def test_quota_message_is_an_error_and_hides_the_key():
    get = lambda *a, **k: Response({"Information": "limit reached for key SECRET"})
    with pytest.raises(api.QuotaError) as error:
        api.fetch("daily", "IBM", "SECRET", get=get, sleep=lambda s: None)
    assert "SECRET" not in str(error.value)


def test_landed_file_is_not_fetched_again(tmp_path):
    api.land(str(tmp_path), "daily", "IBM", "2026-01-10", {"a": 1})
    assert api.already_landed(str(tmp_path), "daily", "IBM", "2026-01-10")
