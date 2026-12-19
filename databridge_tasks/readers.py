"""Streaming readers for uploaded files. Memory stays flat whatever the file size.

CSV: decoded as UTF-8 (a BOM is dropped) straight from the byte stream, one row at a time.
XLSX: openpyxl in read-only mode, which parses the sheet XML as a stream; it needs a seekable file, so the object is
first copied to a temporary file in fixed-size pieces. Cells are read as values only: formulas are never evaluated.
"""

from __future__ import annotations

import csv
import datetime as dt
import io
import tempfile
from dataclasses import dataclass, field
from typing import BinaryIO, Iterator


class FileUnreadable(Exception):
    """The file cannot be read as its type; the message is shown to the operator."""


@dataclass
class HeaderCheck:
    missing: list[str] = field(default_factory=list)
    unexpected: list[str] = field(default_factory=list)
    duplicated: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.missing and not self.duplicated


def check_headers(expected: list[str], got: list[str]) -> HeaderCheck:
    """Every mapped column must be present once. Extra columns are reported and ignored (engine.js checkHeaders)."""
    seen, dup = set(), []
    for h in got:
        if h in seen and h not in dup:
            dup.append(h)
        seen.add(h)
    return HeaderCheck(missing=[c for c in expected if c not in seen], unexpected=[h for h in got if h and h not in expected], duplicated=dup)


def _cell(v):
    if v is None:
        return ""
    if isinstance(v, (dt.datetime, dt.date)):
        return v.isoformat()[:10] if isinstance(v, dt.datetime) and v.time() == dt.time() else v.isoformat()
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    return v if isinstance(v, str) else str(v)


def csv_rows(stream: BinaryIO, max_field_bytes: int) -> Iterator[list[str]]:
    csv.field_size_limit(max_field_bytes)
    text = io.TextIOWrapper(stream, encoding="utf-8-sig", errors="strict", newline="")
    try:
        yield from csv.reader(text)
    except UnicodeDecodeError:
        raise FileUnreadable("The file is not UTF-8 text. Save it as CSV UTF-8 and upload it again.") from None
    except csv.Error as e:
        raise FileUnreadable(f"The CSV file could not be read: {e}") from None


def xlsx_rows(stream: BinaryIO, copy_chunk_bytes: int) -> Iterator[list[str]]:
    from openpyxl import load_workbook

    with tempfile.TemporaryFile() as tmp:
        while True:
            piece = stream.read(copy_chunk_bytes)
            if not piece:
                break
            tmp.write(piece)
        tmp.seek(0)
        try:
            # data_only=False: a formula cell is read as its text ("=..."), which the formula rule then refuses.
            wb = load_workbook(tmp, read_only=True, data_only=False, keep_links=False)
        except Exception as e:  # noqa: BLE001 - any parse failure means the file is not a usable workbook
            raise FileUnreadable(f"The XLSX file could not be opened: {type(e).__name__}") from None
        try:
            ws = wb.worksheets[0]
            for row in ws.iter_rows(values_only=True):
                yield [_cell(v) for v in row]
        finally:
            wb.close()


def file_rows(stream: BinaryIO, kind: str, *, max_field_bytes: int, copy_chunk_bytes: int) -> Iterator[tuple[int, list[str]]]:
    """(line number, cells) for each row, header first. The line number is the row as a spreadsheet shows it
    (header = 1), so an operator can find it. Trailing empty cells and fully empty rows are left out."""
    rows = xlsx_rows(stream, copy_chunk_bytes) if kind == "xlsx" else csv_rows(stream, max_field_bytes)
    for line, row in enumerate(rows, start=1):
        while row and (row[-1] is None or row[-1] == ""):
            row = row[:-1]
        if row:
            yield line, row


def row_dict(header: list[str], cells: list[str]) -> dict[str, str]:
    return {h: (cells[i] if i < len(cells) else "") for i, h in enumerate(header) if h}
