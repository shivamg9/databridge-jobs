import json

import pytest
import requests

from databridge_tasks.backend_client import (
    BackendClient,
    BackendError,
    ClientConfig,
    NotFound,
    StatusNotAllowed,
)

TOKEN = "service-token-for-tests"


class FakeResponse:
    def __init__(self, status: int, body=None):
        self.status_code = status
        self._body = body
        self.content = b"" if body is None else json.dumps(body).encode()
        self.reason = "reason"

    def json(self):
        if self._body is None:
            raise ValueError("no body")
        return self._body


class FakeSession:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []

    def request(self, method, url, json=None, headers=None, timeout=None):
        self.calls.append({"method": method, "url": url, "json": json, "headers": headers, "timeout": timeout})
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def make(*responses, **config):
    session = FakeSession(*responses)
    sleeps = []
    client = BackendClient("http://backend:8000/internal/v1/", TOKEN, ClientConfig(**config) if config else None,
                           session=session, sleep=sleeps.append)
    return client, session, sleeps


def test_sends_service_token_and_timeouts():
    client, session, _ = make(FakeResponse(200, [{"name": "NSIPA Registry"}]), connect_timeout=2, read_timeout=7)
    assert client.list_destinations() == [{"name": "NSIPA Registry"}]
    call = session.calls[0]
    assert call["url"] == "http://backend:8000/internal/v1/destinations/"
    assert call["headers"]["Authorization"] == f"Bearer {TOKEN}"
    assert call["timeout"] == (2, 7)


def test_retries_5xx_with_exponential_backoff_then_succeeds():
    client, session, sleeps = make(FakeResponse(502), FakeResponse(503), FakeResponse(200, {"chunk_rows": 1000}),
                                   retries=3, backoff_seconds=1, max_backoff_seconds=30)
    assert client.get_settings() == {"chunk_rows": 1000}
    assert len(session.calls) == 3
    assert sleeps == [1, 2]


def test_backoff_is_capped():
    client, _, sleeps = make(*[FakeResponse(500)] * 5, FakeResponse(200, {}), retries=5, backoff_seconds=4, max_backoff_seconds=10)
    client.get_settings()
    assert sleeps == [4, 8, 10, 10, 10]


def test_gives_up_after_the_last_retry():
    client, session, sleeps = make(*[FakeResponse(500, {"detail": "boom"})] * 3, retries=2)
    with pytest.raises(BackendError) as err:
        client.get_settings()
    assert err.value.status == 500 and len(session.calls) == 3 and len(sleeps) == 2


@pytest.mark.parametrize("status", [400, 401, 403, 404, 409, 422])
def test_never_retries_4xx(status):
    client, session, sleeps = make(FakeResponse(status, {"detail": "no", "code": "x"}), retries=3)
    with pytest.raises(BackendError):
        client.get_batch("b1")
    assert len(session.calls) == 1 and sleeps == []


def test_409_is_status_not_allowed():
    client, _, _ = make(FakeResponse(409, {"detail": "A batch cannot go from RECEIVED to LOADING.", "code": "status_not_allowed"}))
    with pytest.raises(StatusNotAllowed) as err:
        client.change_status("b1", "LOADING")
    assert err.value.code == "status_not_allowed"


def test_404_is_not_found():
    client, _, _ = make(FakeResponse(404, {"detail": "Batch not found.", "code": "not_found"}))
    with pytest.raises(NotFound):
        client.get_batch("missing")


def test_connection_errors_are_not_retried_by_the_client():
    client, session, _ = make(requests.ConnectionError("refused"), retries=3)
    with pytest.raises(requests.ConnectionError):
        client.get_settings()
    assert len(session.calls) == 1


def test_change_status_body():
    body = {"changed": True, "from_status": "RECEIVED", "batch": {"status": "LANDED"}}
    client, session, _ = make(FakeResponse(200, body))
    assert client.change_status("b1", "LANDED", reason="landed", stage_counts={"landing": {"rows": 3}}) == body
    call = session.calls[0]
    assert call["method"] == "POST" and call["url"].endswith("/batches/b1/status/")
    assert call["json"] == {"to": "LANDED", "reason": "landed", "stage_counts": {"landing": {"rows": 3}}, "detail": {}}


def test_checkpoints():
    client, session, _ = make(FakeResponse(200, {"last_chunk_done": 4}), FakeResponse(200, {"last_chunk_done": 5}))
    assert client.get_checkpoint("b1", "land") == 4
    client.save_checkpoint("b1", "land", 5)
    assert session.calls[1]["method"] == "PUT" and session.calls[1]["json"] == {"last_chunk_done": 5, "detail": {}}


def test_204_returns_none():
    client, _, _ = make(FakeResponse(204))
    assert client.report_stage("b1", "transform", {"chunks_done": 1}) is None


def test_token_never_in_repr_or_errors():
    client, _, _ = make(FakeResponse(401, {"detail": "Invalid service token.", "code": "authentication_failed"}))
    assert TOKEN not in repr(client)
    with pytest.raises(BackendError) as err:
        client.get_settings()
    assert TOKEN not in str(err.value)


def test_requires_url_and_token():
    with pytest.raises(ValueError):
        BackendClient("", TOKEN)
    with pytest.raises(ValueError):
        BackendClient("http://backend", "")


def test_config_from_values_uses_defaults_and_overrides():
    cfg = ClientConfig.from_values(lambda key, default: {"databridge_backend_retries": "5"}.get(key, default))
    assert cfg.retries == 5 and cfg.connect_timeout == 5 and cfg.read_timeout == 30
