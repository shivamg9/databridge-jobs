"""tools/nsipa_preflight.py: every check reports PASS or FAIL, and the preflight never sends a record (no POST)."""

from __future__ import annotations

import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from tools import nsipa_preflight as pf


@pytest.fixture
def server():
    methods: list[str] = []

    class Handler(BaseHTTPRequestHandler):
        def _answer(self):
            methods.append(f"{self.command} {self.path}")
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()

        do_GET = do_POST = do_PUT = do_HEAD = _answer  # noqa: N815

        def log_message(self, *a):
            pass

    srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield methods, srv.server_address[1]
    srv.shutdown()


def test_all_checks_pass_against_a_local_server_with_one_get_and_no_post(server, capsys):
    methods, port = server
    assert pf.main([f"http://127.0.0.1:{port}", "--allow-http", "--timeout", "2"]) == 0
    out = capsys.readouterr().out
    assert "PASS  DNS" in out and "PASS  TCP" in out and "PASS  HTTP" in out and "no record was sent" in out
    assert methods == ["GET /"]


def test_plain_http_is_refused_without_the_stub_flag(server, capsys):
    methods, port = server
    assert pf.main([f"http://127.0.0.1:{port}"]) == 2
    assert methods == []


@pytest.mark.parametrize("endpoint", ["https://host.example/partner/ingest_data", "https://u:p@host.example",
                                      "https://host.example?x=1", "ftp://host.example"])
def test_only_scheme_host_port_is_accepted(endpoint):
    assert pf.main([endpoint]) == 2


def test_tls_failure_is_reported_and_stops_before_https(server, capsys):
    methods, port = server  # a plain-http server cannot complete a TLS handshake
    ok, detail = pf.check_tls("127.0.0.1", port, 2, 14)
    assert not ok and "TLS handshake failed" in detail


def test_closed_port_fails_tcp_and_skips_the_rest(capsys):
    import socket

    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()  # nothing listens there now
    assert pf.main([f"http://127.0.0.1:{port}", "--allow-http", "--timeout", "1"]) == 1
    out = capsys.readouterr().out
    assert "FAIL  TCP" in out and "HTTP " not in out.split("FAIL  TCP")[1].split("preflight:")[0]


def test_unresolvable_host_fails_dns(capsys):
    assert pf.main(["https://no-such-host.invalid", "--timeout", "1"]) == 1
    assert "FAIL  DNS" in capsys.readouterr().out
