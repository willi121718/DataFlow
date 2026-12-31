import asyncio
import ipaddress
import json
import ssl
from decimal import Decimal, InvalidOperation

import httpx

from dataflow.config import Settings

from .records import FIELDS, DatasetError, SourceRecord, check_record_limit

WIRE_SERVER = ipaddress.IPv4Address("168.63.129.16")
SPECIAL_PURPOSE = ipaddress.IPv4Network("192.0.0.0/24")


def retryable_connection(error: httpx.RequestError) -> bool:
    cause: BaseException | None = error
    while cause is not None:
        if isinstance(cause, ssl.SSLCertVerificationError):
            return False
        cause = cause.__cause__
    return isinstance(error, (httpx.ConnectError, httpx.ReadError, httpx.RemoteProtocolError))


def allowed_source(settings: Settings, name: str) -> httpx.URL:
    configured = settings.ingestion_api_sources.get(name)
    if configured is None:
        raise DatasetError("source_not_allowed", "The source is not configured.", 404)
    try:
        url = httpx.URL(configured)
        address = ipaddress.IPv4Address(url.host)
    except (ValueError, httpx.InvalidURL):
        raise DatasetError("unsafe_source", "Use an allowed IPv4 literal source.") from None
    public = (
        address.is_global
        and not address.is_multicast
        and not address.is_reserved
        and address != WIRE_SERVER
        and address not in SPECIAL_PURPOSE
    )
    loopback = address.is_loopback and settings.ingestion_allow_loopback_sources
    if (
        url.userinfo
        or url.query
        or url.fragment
        or not (
            (public and url.scheme == "https") or (loopback and url.scheme in {"http", "https"})
        )
    ):
        raise DatasetError("unsafe_source", "The configured source is not an allowed origin.")
    return url


def unique_object(items: list[tuple[str, object]]) -> dict[str, object]:
    result = dict(items)
    if len(result) != len(items):
        raise ValueError("Duplicate JSON object keys.")
    return result


def parse_json(body: bytes, max_records: int) -> list[SourceRecord]:
    try:
        records = json.loads(
            body.decode("utf-8-sig"),
            parse_float=Decimal,
            parse_constant=Decimal,
            object_pairs_hook=unique_object,
        )
    except (ValueError, InvalidOperation, RecursionError):
        raise DatasetError(
            "malformed_json", "The source did not return valid UTF-8 JSON."
        ) from None
    if not isinstance(records, list):
        raise DatasetError("invalid_dataset_schema", "The JSON dataset must be an array.")
    if not records:
        raise DatasetError("empty_dataset", "The source contains no records.")
    check_record_limit(len(records), max_records)
    columns = {key for record in records if isinstance(record, dict) for key in record}
    if not set(FIELDS).issubset(columns):
        raise DatasetError("invalid_dataset_schema", "The dataset lacks one or more sales fields.")
    return [SourceRecord(index, record) for index, record in enumerate(records, start=1)]


async def fetch_api(
    settings: Settings, name: str, *, transport: httpx.AsyncBaseTransport | None = None
) -> list[SourceRecord]:
    url = allowed_source(settings, name)
    body = bytearray()
    try:
        async with asyncio.timeout(settings.ingestion_api_timeout_seconds):
            async with (
                httpx.AsyncClient(
                    follow_redirects=False,
                    trust_env=False,
                    timeout=settings.ingestion_api_timeout_seconds,
                    transport=transport,
                ) as client,
                client.stream(
                    "GET",
                    url,
                    headers={"Accept": "application/json", "Accept-Encoding": "identity"},
                ) as response,
            ):
                if response.status_code != 200:
                    raise DatasetError(
                        "upstream_http_error",
                        "The source did not return HTTP 200.",
                        502,
                        retryable=response.status_code in {408, 429, 500, 502, 503, 504},
                    )
                if response.headers.get("Content-Encoding", "identity").lower() != "identity":
                    raise DatasetError(
                        "upstream_encoding", "Compressed API responses are unsupported.", 502
                    )
                limit = settings.ingestion_max_response_bytes
                length = response.headers.get("Content-Length", "")
                if (
                    length.isascii()
                    and length.isdecimal()
                    and (len(length) > 18 or int(length) > limit)
                ):
                    raise DatasetError(
                        "response_limit", "The source exceeds the response size limit.", 413
                    )
                async for chunk in response.aiter_bytes(chunk_size=65536):
                    if len(body) + len(chunk) > limit:
                        raise DatasetError(
                            "response_limit", "The source exceeds the response size limit.", 413
                        )
                    body.extend(chunk)
    except (TimeoutError, httpx.TimeoutException):
        raise DatasetError(
            "upstream_timeout", "The source did not respond in time.", 504, retryable=True
        ) from None
    except httpx.RequestError as error:
        raise DatasetError(
            "upstream_connection",
            "The source connection failed.",
            502,
            retryable=retryable_connection(error),
        ) from None
    return parse_json(bytes(body), settings.ingestion_max_records)
