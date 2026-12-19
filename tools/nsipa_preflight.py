"""Preflight for the NSIPA Registry: can the jobs engine reach the endpoint? Sends no record.

    docker compose exec -T airflow-worker python - https://staff-nsr.openg2p.dpiforall.com < tools/nsipa_preflight.py

(Git Bash: prefix with MSYS_NO_PATHCONV=1.) Run it in the Airflow worker: that is where the sends come from, with its
DNS, proxy and CA bundle. Each check prints PASS or FAIL; the exit code is 0 only if all pass.

  1. DNS       the host resolves (every address is listed)
  2. TCP       a connection to the port opens within --timeout seconds
  3. TLS       the handshake succeeds with certificate and host name verification, using the same CA bundle as the
               sender (certifi, through requests); the certificate's subject, issuer and days to expiry are shown,
               and fewer than --min-days days left is a failure
  4. HTTPS     GET <endpoint>/ (the base URL only, no body, never the ingestion path) returns any HTTP status:
               that proves an HTTP server answers. Nothing is POSTed, so nothing can be ingested.

Only scheme://host[:port] is accepted, like the destination row; plain http is refused unless --allow-http (local
stub only), and then the TLS check is skipped.
"""

from __future__ import annotations

import argparse
import socket
import ssl
import sys
import time
from datetime import datetime, timezone
from urllib.parse import urlsplit


def ca_bundle() -> str | None:
    try:
        import certifi
        return certifi.where()
    except ImportError:  # the system store then
        return None


def check_dns(host: str, port: int) -> tuple[bool, str, list[str]]:
    try:
        infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except socket.gaierror as e:
        return False, f"{host} does not resolve ({e})", []
    addrs = sorted({i[4][0] for i in infos})
    return True, f"{host} -> {', '.join(addrs)}", addrs


def check_tcp(host: str, port: int, timeout: float) -> tuple[bool, str]:
    started = time.monotonic()
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True, f"{host}:{port} open in {int((time.monotonic() - started) * 1000)} ms"
    except OSError as e:
        return False, f"{host}:{port} did not open within {timeout:g} s ({type(e).__name__}: {e})"


def _name(parts) -> str:
    return ", ".join(f"{k}={v}" for rdn in parts for k, v in rdn)


def check_tls(host: str, port: int, timeout: float, min_days: int) -> tuple[bool, str]:
    ctx = ssl.create_default_context(cafile=ca_bundle())
    try:
        with socket.create_connection((host, port), timeout=timeout) as raw:
            with ctx.wrap_socket(raw, server_hostname=host) as tls:
                cert = tls.getpeercert()
                version = tls.version()
    except ssl.SSLCertVerificationError as e:
        return False, f"certificate not trusted for {host}: {e.verify_message}"
    except (ssl.SSLError, OSError) as e:
        return False, f"TLS handshake failed ({type(e).__name__}: {e})"
    expires = datetime.fromtimestamp(ssl.cert_time_to_seconds(cert["notAfter"]), tz=timezone.utc)
    days = (expires - datetime.now(timezone.utc)).days
    detail = (f"{version}; subject {_name(cert.get('subject', ()))}; issuer {_name(cert.get('issuer', ()))}; "
              f"expires {expires:%Y-%m-%d} ({days} days)")
    if days < min_days:
        return False, f"{detail}: fewer than {min_days} days left"
    return True, detail


def check_https(base: str, timeout: float) -> tuple[bool, str]:
    import requests

    url = base + "/"
    try:
        r = requests.get(url, timeout=(timeout, timeout), allow_redirects=False, verify=ca_bundle() or True,
                         headers={"Accept": "*/*"})
    except requests.exceptions.RequestException as e:
        return False, f"GET {url} failed ({type(e).__name__})"
    server = r.headers.get("Server", "-")
    return True, f"GET {url} -> HTTP {r.status_code} in {int(r.elapsed.total_seconds() * 1000)} ms (server: {server})"


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("endpoint", help="scheme://host[:port], as in the destination row")
    p.add_argument("--timeout", type=float, default=10.0, help="seconds per check (default 10)")
    p.add_argument("--min-days", type=int, default=14, help="fail if the certificate expires sooner (default 14)")
    p.add_argument("--allow-http", action="store_true", help="local stub only: plain http, no TLS check")
    a = p.parse_args(argv)

    parts = urlsplit(a.endpoint.rstrip("/"))
    if parts.scheme not in ("https", "http") or not parts.hostname or parts.path or parts.query or parts.username:
        print("FAIL  endpoint must be scheme://host[:port] only")
        return 2
    if parts.scheme == "http" and not a.allow_http:
        print("FAIL  the endpoint must use https (--allow-http is for a local stub only)")
        return 2
    host, port = parts.hostname, parts.port or (443 if parts.scheme == "https" else 80)
    base = f"{parts.scheme}://{parts.netloc}"

    results = []

    def report(name, ok, detail):
        results.append(ok)
        print(f"{'PASS' if ok else 'FAIL'}  {name:<6} {detail}")
        return ok

    ok, detail, _ = check_dns(host, port)
    if report("DNS", ok, detail) and report("TCP", *check_tcp(host, port, a.timeout)):
        if parts.scheme == "https":
            report("TLS", *check_tls(host, port, a.timeout, a.min_days))
        else:
            print("SKIP  TLS    plain http (local stub)")
        if all(results):
            report("HTTPS" if parts.scheme == "https" else "HTTP", *check_https(base, a.timeout))
    print("preflight:", "all checks passed; no record was sent" if all(results) else "FAILED; no record was sent")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
