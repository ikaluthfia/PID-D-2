from typing import Any

from src.dashboard.app import create_app


class StubDashboardSource:
    def positions(self) -> dict[str, Any]:
        return {"latest_data_timestamp": None, "positions": []}

    def kpi(self) -> dict[str, Any]:
        return {"active_trucks": 0}

    def alerts(self) -> dict[str, Any]:
        return {"alerts": []}

    def scores(self) -> dict[str, Any]:
        return {"date": None, "lowest": [], "highest": []}

    def dq(self) -> dict[str, Any]:
        return {"rows": []}


def test_dashboard_page_and_api_routes() -> None:
    client = create_app(StubDashboardSource()).test_client()

    assert client.get("/").status_code == 200
    assert client.get("/health").json == {"status": "ok"}
    assert client.get("/api/positions").json == {
        "latest_data_timestamp": None,
        "positions": [],
    }
    assert client.get("/api/kpi").json == {"active_trucks": 0}
    assert client.get("/api/alerts").json == {"alerts": []}
    assert client.get("/api/scores").json == {
        "date": None,
        "lowest": [],
        "highest": [],
    }
    assert client.get("/api/dq").json == {"rows": []}
