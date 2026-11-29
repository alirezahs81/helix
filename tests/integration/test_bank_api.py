"""End-to-end API tests against the fully wired Bank Account application."""

from __future__ import annotations

import pytest
from bank_account.app import build_bank_app
from fastapi.testclient import TestClient


@pytest.fixture
async def client(tmp_path):
    """A TestClient over the bank app backed by a temp SQLite database.

    Args:
        tmp_path: Pytest temp dir.

    Yields:
        The test client.
    """
    from sqlalchemy.ext.asyncio import create_async_engine

    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'bank.db'}")
    app = await build_bank_app(engine=engine)
    with TestClient(app) as test_client:
        yield test_client


def test_health(client: TestClient) -> None:
    """The health endpoint reports ok."""
    response = client.get("/health")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert "version" in body


def test_metrics_endpoint(client: TestClient) -> None:
    """Prometheus metrics are exposed."""
    response = client.get("/metrics")
    assert response.status_code == 200
    assert "helix_commands_total" in response.text


def test_account_lifecycle(client: TestClient) -> None:
    """Open, deposit, withdraw, read model and close an account."""
    opened = client.post("/accounts/ACC-1", json={"owner": "Alice"})
    assert opened.status_code == 200
    assert opened.json()["version"] == 1

    assert client.post("/accounts/ACC-1/deposit", json={"amount": "100"}).status_code == 200
    assert client.post("/accounts/ACC-1/withdraw", json={"amount": "30"}).status_code == 200

    row = client.get("/accounts/ACC-1")
    assert row.status_code == 200
    body = row.json()
    assert body["balance"] == "70"
    assert body["deposit_count"] == 1
    assert body["withdrawal_count"] == 1

    # Accounts can only be closed at zero balance.
    blocked = client.post("/accounts/ACC-1/close")
    assert blocked.status_code == 422
    client.post("/accounts/ACC-1/withdraw", json={"amount": "70"})
    closed = client.post("/accounts/ACC-1/close")
    assert closed.status_code == 200


def test_overdraft_rejected_problem_details(client: TestClient) -> None:
    """Overdraft rejections render RFC 7807 problem details."""
    client.post("/accounts/ACC-2", json={"owner": "Bob"})
    response = client.post("/accounts/ACC-2/withdraw", json={"amount": "10"})
    assert response.status_code == 422
    assert response.headers["content-type"].startswith("application/problem+json")
    body = response.json()
    assert body["title"] == "Domain rule violated"
    assert "Insufficient funds" in body["detail"]


def test_validation_error_problem_details(client: TestClient) -> None:
    """Malformed payloads render RFC 7807 with field errors."""
    response = client.post("/accounts/ACC-3", json={"owner": ""})
    assert response.status_code == 422
    body = response.json()
    assert body["title"] == "Request validation failed"
    assert any(e["field"] == "owner" for e in body["errors"])


def test_unknown_route_problem_details(client: TestClient) -> None:
    """Unknown accounts return problem details."""
    response = client.get("/accounts/ACC-404")
    assert response.status_code == 404


def test_event_history_endpoint(client: TestClient) -> None:
    """The stream history endpoint returns ordered events."""
    client.post("/accounts/ACC-4", json={"owner": "Carol"})
    client.post("/accounts/ACC-4/deposit", json={"amount": "5"})
    history = client.get("/streams/Account/ACC-4/events")
    assert history.status_code == 200
    events = history.json()
    assert [e["version"] for e in events] == [1, 2]
    assert events[0]["event"]["type"] == "AccountOpened"


def test_temporal_query_by_version(client: TestClient) -> None:
    """Temporal queries reconstruct state at a past version."""
    client.post("/accounts/ACC-5", json={"owner": "Dave"})
    client.post("/accounts/ACC-5/deposit", json={"amount": "50"})
    client.post("/accounts/ACC-5/deposit", json={"amount": "25"})

    now = client.get("/accounts/ACC-5").json()
    assert now["balance"] == "75"
    past = client.get("/streams/Account/ACC-5/at", params={"version": 1})
    assert past.status_code == 200
    body = past.json()
    assert body["state"]["balance"] == "0"
    assert body["as_of_version"] == 1

    mid = client.get("/streams/Account/ACC-5/at", params={"version": 2})
    assert mid.json()["state"]["balance"] == "50"


def test_temporal_query_requires_one_param(client: TestClient) -> None:
    """Calling the temporal endpoint without bounds is an error."""
    client.post("/accounts/ACC-6", json={"owner": "Eve"})
    response = client.get("/streams/Account/ACC-6/at")
    assert response.status_code == 422


def test_transfer_saga_success(client: TestClient) -> None:
    """A valid transfer completes through the saga."""
    client.post("/accounts/ACC-7", json={"owner": "Frank"})
    client.post("/accounts/ACC-8", json={"owner": "Grace"})
    client.post("/accounts/ACC-7/deposit", json={"amount": "100"})
    response = client.post(
        "/accounts/transfers",
        json={"transfer_id": "TRF-1", "source": "ACC-7", "target": "ACC-8", "amount": "40"},
    )
    assert response.status_code == 200

    transfer = client.get("/accounts/transfers/TRF-1").json()
    assert transfer["state"]["status"] == "completed"

    source = client.get("/accounts/ACC-7").json()
    assert source["balance"] == "60"


def test_transfer_saga_compensates(client: TestClient) -> None:
    """An invalid transfer compensates and is marked failed."""
    client.post("/accounts/ACC-9", json={"owner": "Hank"})
    response = client.post(
        "/accounts/transfers",
        json={"transfer_id": "TRF-2", "source": "ACC-9", "target": "ACC-404", "amount": "10"},
    )
    # The withdrawal fails -> saga compensates -> transfer marked failed.
    transfer = client.get("/accounts/transfers/TRF-2").json()
    assert transfer["state"]["status"] == "failed"
    _ = response


def test_generic_command_endpoint(client: TestClient) -> None:
    """The generic /commands endpoint dispatches by type name."""
    response = client.post(
        "/commands",
        json={
            "type": "OpenAccount",
            "aggregate_id": "ACC-10",
            "payload": {"owner": "Ivy"},
        },
    )
    assert response.status_code == 200
    assert response.json()["aggregate_type"] == "Account"

    unknown = client.post(
        "/commands",
        json={"type": "Nope", "aggregate_id": "X", "payload": {}},
    )
    assert unknown.status_code == 404


def test_generic_command_idempotency(client: TestClient) -> None:
    """The generic endpoint honours idempotency keys."""
    payload = {
        "type": "OpenAccount",
        "aggregate_id": "ACC-11",
        "payload": {"owner": "Judy"},
        "idempotency_key": "op-99",
    }
    first = client.post("/commands", json=payload)
    second = client.post("/commands", json=payload)
    assert first.json()["version"] == second.json()["version"]
    assert second.json()["replayed"] is True


def test_projection_rebuild_endpoint(client: TestClient) -> None:
    """Projection rebuild replays the entire log."""
    client.post("/accounts/ACC-12", json={"owner": "Kate"})
    client.post("/accounts/ACC-12/deposit", json={"amount": "10"})
    response = client.post("/projections/account-summaries/rebuild")
    assert response.status_code == 200
    assert response.json() == 2
    row = client.get("/accounts/ACC-12").json()
    assert row["balance"] == "10"

    unknown = client.post("/projections/nope/rebuild")
    assert unknown.status_code == 404


def test_projection_position_endpoint(client: TestClient) -> None:
    """The projection position endpoint reports the checkpoint."""
    client.post("/accounts/ACC-13", json={"owner": "Liam"})
    position = client.get("/projections/account-summaries/position").json()
    assert position >= 1


def test_websocket_events(client: TestClient) -> None:
    """The WebSocket endpoint streams appended events."""
    with client.websocket_connect("/ws/events") as ws:
        client.post("/accounts/ACC-14", json={"owner": "Mia"})
        message = ws.receive_json()
        assert message["event"]["type"] == "AccountOpened"
        assert message["event"]["aggregate_id"] == "ACC-14"
