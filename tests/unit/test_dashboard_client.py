import httpx
import pytest

from dashboard.client import ApiClient, BackendError


def test_dashboard_client_pages_and_uses_backend_download() -> None:
    def backend(request):
        if request.url.path.endswith("/export"):
            return httpx.Response(200, content=b"csv")
        offset = int(request.url.params["offset"])
        return httpx.Response(200, json={"items": [{"id": offset}], "total": 2})

    api = ApiClient("http://127.0.0.1:8000", httpx.MockTransport(backend))
    assert api.rows("/api/v1/jobs") == [{"id": 0}, {"id": 1}]
    assert api.download("run-id", "csv") == b"csv"


def test_dashboard_client_rejects_nonloopback_and_hides_errors() -> None:
    with pytest.raises(BackendError, match="loopback"):
        ApiClient("https://1.1.1.1")

    api = ApiClient(
        "http://127.0.0.1",
        httpx.MockTransport(
            lambda _: httpx.Response(
                503, json={"error": {"code": "database_unavailable", "message": "private"}}
            )
        ),
    )
    with pytest.raises(BackendError, match="database_unavailable") as error:
        api.data("GET", "/api/v1/jobs")
    assert "private" not in str(error.value)

    def bad_network(request):
        raise httpx.ConnectError("private transport details", request=request)

    api = ApiClient("http://127.0.0.1", httpx.MockTransport(bad_network))
    with pytest.raises(BackendError, match="tidak terjangkau") as error:
        api.data("GET", "/api/v1/jobs")
    assert "private" not in str(error.value)


def test_streamlit_app_renders_overview_and_handles_backend_error(monkeypatch) -> None:
    from pathlib import Path

    from streamlit.testing.v1 import AppTest

    class FixtureBackend:
        def __init__(self, _backend):
            pass

        def rows(self, _path):
            return [
                {"id": "fixture-123", "status": "completed", "created_at": "2026-12-31T09:00:00Z"}
            ]

        def data(self, _, path):
            if path.endswith("summary"):
                return {
                    "total_revenue": "37.40",
                    "total_quantity": 6,
                    "transaction_count": 3,
                    "unique_products": 2,
                    "average_transaction_value": "12.47",
                }
            return []

    monkeypatch.setattr("dashboard.client.ApiClient", FixtureBackend)
    dashboard = Path(__file__).resolve().parents[2] / "dashboard" / "app.py"
    app = AppTest.from_file(str(dashboard), default_timeout=20).run()
    assert not app.exception and not app.error
    assert app.metric[0].label == "Pendapatan"
    assert app.metric[0].value == "37.40"
    assert app.sidebar.radio[0].options == [
        "Overview",
        "Data Ingestion",
        "Data Quality",
        "Automation",
        "Reports",
    ]

    def unavailable(_backend):
        raise BackendError("Backend tidak terjangkau.")

    monkeypatch.setattr("dashboard.client.ApiClient", unavailable)
    app.run()
    assert not app.exception
    assert app.error[0].value == "Backend tidak terjangkau."
