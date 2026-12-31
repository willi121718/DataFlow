import ipaddress
import re

import httpx


class BackendError(Exception):
    """An error with a display-safe message."""


class ApiClient:
    def __init__(self, backend: str, transport: httpx.BaseTransport | None = None) -> None:
        try:
            url = httpx.URL(backend)
            address = ipaddress.ip_address(url.host)
        except (ValueError, httpx.InvalidURL):
            raise BackendError("Alamat backend harus memakai IP loopback.") from None
        if (
            not address.is_loopback
            or url.scheme not in {"http", "https"}
            or url.userinfo
            or url.query
            or url.fragment
            or url.path not in {"", "/"}
        ):
            raise BackendError("Gunakan alamat dasar backend loopback.")
        self.backend = url
        self.transport = transport

    def request(self, method: str, path: str, **kwargs) -> httpx.Response:
        if not path.startswith("/api/v1/"):
            raise BackendError("Path API tidak valid.")
        try:
            with httpx.Client(
                base_url=self.backend,
                trust_env=False,
                follow_redirects=False,
                timeout=httpx.Timeout(75, connect=3),
                transport=self.transport,
            ) as client:
                return client.request(method, path, **kwargs)
        except httpx.RequestError:
            raise BackendError(
                "Backend tidak terjangkau. Periksa layanan FastAPI dan riwayat job."
            ) from None

    def check(self, response: httpx.Response) -> None:
        if response.is_success:
            return
        code = None
        try:
            code = response.json()["error"]["code"]
        except (ValueError, TypeError, KeyError):
            pass
        suffix = (
            f", {code}" if isinstance(code, str) and re.fullmatch(r"[a-z0-9_]{1,64}", code) else ""
        )
        raise BackendError(f"Backend menolak operasi (HTTP {response.status_code}{suffix}).")

    def data(self, method: str, path: str, **kwargs):
        response = self.request(method, path, **kwargs)
        self.check(response)
        return response.json()

    def rows(self, path: str) -> list[dict]:
        records = []
        while True:
            page = self.data("GET", path, params={"offset": len(records), "limit": 100})
            batch = page["items"]
            records.extend(batch)
            if not batch or len(records) >= page["total"]:
                return records

    def ingest(self, kind: str, *, files=None, source: str | None = None) -> dict:
        arguments = {"json": {"source": source}} if kind == "api" else {"files": files}
        response = self.request("POST", f"/api/v1/ingestions/{kind}", **arguments)
        try:
            data = response.json()
        except ValueError:
            self.check(response)
            raise BackendError("Backend mengembalikan hasil ingestion yang tidak valid.") from None
        if response.is_success or (
            isinstance(data, dict) and data.get("id") and data.get("status") == "failed"
        ):
            return data
        self.check(response)

    def download(self, run_id: str, kind: str) -> bytes:
        response = self.request(
            "GET", f"/api/v1/analytics/{run_id}/export", params={"format": kind}
        )
        self.check(response)
        return response.content
