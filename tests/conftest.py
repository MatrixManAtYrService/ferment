import pytest

from ferment.lab import airflow


@pytest.fixture(autouse=True)
def airflow3(request, monkeypatch):
    """Answer `airflow.api()` with Airflow 3 without asking, unless the test is marked `asks_airflow`."""
    if "asks_airflow" not in request.keywords:
        monkeypatch.setattr(airflow, "api", lambda http=None: airflow.V3)
