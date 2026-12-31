import csv
import posixpath
import re
import zlib
from io import BytesIO, StringIO
from xml.etree import ElementTree as XML
from zipfile import ZIP_DEFLATED, ZIP_STORED, BadZipFile, ZipFile

from fastapi import Request
from openpyxl.utils.exceptions import InvalidFileException
from pandas import ExcelFile
from python_multipart.exceptions import MultipartParseError
from starlette.datastructures import UploadFile
from starlette.exceptions import HTTPException
from starlette.requests import ClientDisconnect

from .records import (
    DatasetError,
    SourceRecord,
    check_record_limit,
    require_records,
    validate_header,
)

SHEET_NS = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
REL_ID = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id"
WORKBOOK_TYPE = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"
CELL_REFERENCE = re.compile(r"([A-Z]+)[1-9][0-9]*")
MULTIPART_OVERHEAD = 64 * 1024
MAX_ZIP_ENTRIES = 1024


async def read_upload(request: Request, max_bytes: int) -> bytes:
    if (
        request.headers.get("Content-Type", "").split(";", 1)[0].strip().lower()
        != "multipart/form-data"
    ):
        raise DatasetError("invalid_upload", "Send one multipart file field.", 415)
    wire_limit = max_bytes + MULTIPART_OVERHEAD
    length = request.headers.get("Content-Length", "")
    if length.isascii() and length.isdecimal() and (len(length) > 18 or int(length) > wire_limit):
        raise DatasetError("upload_limit", "The upload exceeds the size limit.", 413)
    body = bytearray()
    try:
        async for chunk in request.stream():
            if len(body) + len(chunk) > wire_limit:
                raise DatasetError("upload_limit", "The upload exceeds the size limit.", 413)
            body.extend(chunk)
    except ClientDisconnect:
        raise DatasetError("incomplete_upload", "The upload did not finish.", 400) from None

    async def receive() -> dict:
        return {"type": "http.request", "body": bytes(body), "more_body": False}

    bounded_request = Request(request.scope, receive)
    try:
        async with bounded_request.form(max_files=1, max_fields=0) as form:
            upload = form.get("file")
            if not isinstance(upload, UploadFile):
                raise DatasetError("invalid_upload", "Send a file in the file field.", 422)
            if upload.size is not None and upload.size > max_bytes:
                raise DatasetError("upload_limit", "The upload exceeds the size limit.", 413)
            data = await upload.read(max_bytes + 1)
            if len(data) > max_bytes:
                raise DatasetError("upload_limit", "The upload exceeds the size limit.", 413)
            return data
    except (HTTPException, MultipartParseError):
        raise DatasetError(
            "invalid_upload", "The multipart upload could not be read.", 400
        ) from None


def parse_csv(data: bytes, max_records: int) -> list[SourceRecord]:
    result: list[SourceRecord] = []
    try:
        reader = csv.reader(StringIO(data.decode("utf-8-sig"), newline=""), strict=True)
        first = next(reader, None)
        if not first:
            raise DatasetError("empty_dataset", "The source contains no records.")
        header = validate_header(first)
        for number, cells in enumerate(reader, start=2):
            check_record_limit(number - 1, max_records)
            payload: dict[str, object] = dict(zip(header, cells))
            issue = None
            if len(cells) > len(header):
                payload["_extra"] = cells[len(header) :]
                issue = DatasetError(
                    "unexpected_fields", "The record has more cells than the header."
                )
            result.append(SourceRecord(number, payload, issue))
    except (UnicodeError, csv.Error):
        raise DatasetError("malformed_csv", "The source is not a valid UTF-8 CSV file.") from None
    return require_records(result)


def bounded_workbook(archive: ZipFile, max_expanded_bytes: int) -> BytesIO:
    members = archive.infolist()
    if (
        len(members) > MAX_ZIP_ENTRIES
        or sum(item.file_size for item in members) > max_expanded_bytes
    ):
        raise DatasetError(
            "excel_expanded_limit", "The Excel archive exceeds the expansion limit.", 413
        )
    seen = set()
    expanded_bytes = 0
    result = BytesIO()
    # Give the workbook library a bounded, uncompressed copy instead of the original ZIP.
    with ZipFile(result, "w", compression=ZIP_STORED) as safe:
        for item in members:
            name = item.filename
            folded = name.lower()
            if (
                name in seen
                or name.startswith("/")
                or "\\" in name
                or ".." in name.split("/")
                or item.flag_bits & 1
                or item.compress_type not in (ZIP_STORED, ZIP_DEFLATED)
                or folded.endswith("vbaproject.bin")
                or folded.startswith("xl/externallinks/")
            ):
                raise DatasetError("unsafe_excel", "The Excel archive has unsupported content.")
            seen.add(name)
            data = bytearray()
            with archive.open(item) as member:
                while chunk := member.read(65536):
                    expanded_bytes += len(chunk)
                    if expanded_bytes > max_expanded_bytes:
                        raise DatasetError(
                            "excel_expanded_limit",
                            "The Excel archive exceeds the expansion limit.",
                            413,
                        )
                    data.extend(chunk)
            if folded.endswith((".xml", ".rels")):
                text = data.decode("utf-8-sig").upper()
                if "\0" in text or "<!DOCTYPE" in text or "<!ENTITY" in text:
                    raise DatasetError("unsafe_excel", "Excel XML declarations are unsupported.")
            safe.writestr(name, data)
        content = XML.fromstring(safe.read("[Content_Types].xml"))
        if not any(item.get("ContentType") == WORKBOOK_TYPE for item in content):
            raise DatasetError("invalid_excel", "Use a standard .xlsx workbook.")
    result.seek(0)
    return result


def worksheet_part(archive: ZipFile, title: str) -> str:
    workbook = XML.fromstring(archive.read("xl/workbook.xml"))
    links = XML.fromstring(archive.read("xl/_rels/workbook.xml.rels"))
    for sheet in workbook.findall(f"{SHEET_NS}sheets/{SHEET_NS}sheet"):
        if sheet.get("name") != title:
            continue
        for link in links:
            if link.get("Id") == sheet.get(REL_ID) and link.get("TargetMode") != "External":
                target = link.get("Target", "")
                path = (
                    target.lstrip("/")
                    if target.startswith("/")
                    else posixpath.normpath("xl/" + target)
                )
                if path.startswith("xl/worksheets/") and path in archive.namelist():
                    return path
    raise DatasetError("invalid_worksheet", "The first worksheet is unavailable.")


def numeric_cells(archive: ZipFile, part: str, max_records: int) -> dict[str, str]:
    # OpenPyXL exposes native decimal cells as floats. Preserve the source's exact XML values.
    numbers: dict[str, str] = {}
    row_count = 0
    with archive.open(part) as source:
        for _, node in XML.iterparse(source, events=("end",)):
            if node.tag != SHEET_NS + "row":
                continue
            row_count += 1
            check_record_limit(max(row_count, int(node.get("r", row_count))) - 1, max_records)
            for cell in node.findall(SHEET_NS + "c"):
                number = cell.findtext(SHEET_NS + "v")
                formula = cell.find(SHEET_NS + "f")
                inline = cell.find(SHEET_NS + "is")
                if number is None and formula is None and inline is None:
                    continue
                reference = cell.get("r", "")
                position = CELL_REFERENCE.fullmatch(reference)
                if position is None:
                    raise DatasetError(
                        "invalid_worksheet", "The worksheet has an invalid cell address."
                    )
                if position.group(1) not in {"A", "B", "C", "D"}:
                    raise DatasetError(
                        "invalid_headers", "The worksheet exceeds the four sales columns."
                    )
                if number is not None and formula is None and cell.get("t", "n") == "n":
                    numbers[reference] = number
            node.clear()
    return numbers


def parse_excel(data: bytes, max_records: int, max_expanded_bytes: int) -> list[SourceRecord]:
    try:
        with ZipFile(BytesIO(data)) as original:
            workbook_data = bounded_workbook(original, max_expanded_bytes)
        with ZipFile(workbook_data) as archive:
            with ExcelFile(
                BytesIO(workbook_data.getbuffer()),
                engine="openpyxl",
                engine_kwargs={"read_only": True, "data_only": False, "keep_links": False},
            ) as excel:
                if not excel.book.worksheets:
                    raise DatasetError("invalid_worksheet", "The workbook contains no worksheet.")
                sheet = excel.book.worksheets[0]
                numbers = numeric_cells(archive, worksheet_part(archive, sheet.title), max_records)
                sheet.reset_dimensions()
                rows = sheet.iter_rows(max_col=4)
                first = [cell.value for cell in next(rows, ())]
                if not any(value is not None for value in first):
                    raise DatasetError("empty_dataset", "The source contains no records.")
                header = validate_header(first)
                result = []
                for number, cells in enumerate(rows, start=2):
                    check_record_limit(number - 1, max_records)
                    payload = {}
                    issue = None
                    for field, cell in zip(header, cells):
                        value = cell.value
                        if cell.data_type == "f":
                            value = getattr(value, "text", value)
                            issue = DatasetError("excel_formula", "Formula cells are unsupported.")
                        elif cell.data_type == "e":
                            issue = DatasetError(
                                "invalid_excel_cell", "Excel error cells are unsupported."
                            )
                        elif (
                            field in ("quantity", "price")
                            and value is not None
                            and cell.data_type == "n"
                        ):
                            value = numbers.get(cell.coordinate, value)
                        payload[field] = value
                    result.append(SourceRecord(number, payload, issue))
                return require_records(result)
    except DatasetError:
        raise
    except (
        BadZipFile,
        InvalidFileException,
        OSError,
        RuntimeError,
        KeyError,
        TypeError,
        ValueError,
        XML.ParseError,
        EOFError,
        IndexError,
        zlib.error,
    ):
        raise DatasetError("invalid_excel", "The .xlsx workbook could not be read.") from None
