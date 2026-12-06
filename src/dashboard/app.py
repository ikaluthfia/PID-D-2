"""Aplikasi Flask dashboard armada."""

from typing import Any, Protocol

from flask import Flask, jsonify, render_template

from src.dashboard.repository import DashboardRepository


class DashboardSource(Protocol):
    """Kontrak data yang digunakan route dashboard."""

    def positions(self) -> dict[str, Any]: ...

    def kpi(self) -> dict[str, Any]: ...

    def alerts(self) -> dict[str, Any]: ...

    def scores(self) -> dict[str, Any]: ...

    def dq(self) -> dict[str, Any]: ...


def create_app(repository: DashboardSource | None = None) -> Flask:
    """Membuat aplikasi Flask dengan repository yang dapat diganti saat tes."""
    data = repository if repository is not None else DashboardRepository()
    app = Flask(__name__)

    @app.get("/")
    def index():
        return render_template("index.html")

    @app.get("/health")
    def health():
        return jsonify({"status": "ok"})

    @app.get("/api/positions")
    def positions():
        return jsonify(data.positions())

    @app.get("/api/kpi")
    def kpi():
        return jsonify(data.kpi())

    @app.get("/api/alerts")
    def alerts():
        return jsonify(data.alerts())

    @app.get("/api/scores")
    def scores():
        return jsonify(data.scores())

    @app.get("/api/dq")
    def dq():
        return jsonify(data.dq())

    return app


app = create_app()


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8050)
