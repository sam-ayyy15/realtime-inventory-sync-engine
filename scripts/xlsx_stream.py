"""Streams rows out of an .xlsx file using only the standard library.

Why not pandas.read_excel / openpyxl: the UCI Online Retail II workbook is
~1M rows, and loading it whole costs 2-3GB of RAM - more than this 8GB dev
laptop can spare while Docker is running. An .xlsx file is just a zip of
XML parts, so iterparse-ing the sheet XML and clearing each row after
reading it keeps memory flat (only the shared-strings table, ~50K short
strings, is held in memory).
"""

from __future__ import annotations

import re
import zipfile
from collections.abc import Iterator
from datetime import datetime, timedelta
from xml.etree.ElementTree import iterparse

_NS = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
_REL_NS = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}"
_EXCEL_EPOCH = datetime(1899, 12, 30)
_COL_RE = re.compile(r"([A-Z]+)")


def _col_index(cell_ref: str) -> int:
    letters = _COL_RE.match(cell_ref).group(1)
    index = 0
    for ch in letters:
        index = index * 26 + (ord(ch) - ord("A") + 1)
    return index - 1


def excel_serial_to_datetime(value: float) -> datetime:
    """Excel stores datetimes as fractional days since 1899-12-30."""
    return _EXCEL_EPOCH + timedelta(days=value)


def _shared_strings(zf: zipfile.ZipFile) -> list[str]:
    if "xl/sharedStrings.xml" not in zf.namelist():
        return []
    strings: list[str] = []
    with zf.open("xl/sharedStrings.xml") as f:
        for _, elem in iterparse(f, events=("end",)):
            if elem.tag == f"{_NS}si":
                strings.append("".join(t.text or "" for t in elem.iter(f"{_NS}t")))
                elem.clear()
    return strings


def _sheet_paths(zf: zipfile.ZipFile) -> dict[str, str]:
    """Maps sheet name -> zip member path, via workbook.xml + its rels."""
    from xml.etree.ElementTree import fromstring

    workbook = fromstring(zf.read("xl/workbook.xml"))
    rels = fromstring(zf.read("xl/_rels/workbook.xml.rels"))
    rel_targets = {r.get("Id"): r.get("Target") for r in rels}
    paths = {}
    for sheet in workbook.iter(f"{_NS}sheet"):
        target = rel_targets[sheet.get(f"{_REL_NS}id")].lstrip("/")
        paths[sheet.get("name")] = target if target.startswith("xl/") else f"xl/{target}"
    return paths


def iter_rows(xlsx_file, sheet_name: str | None = None) -> Iterator[list]:
    """Yields each row of one sheet as a list of str/float/None cells.

    `xlsx_file` may be a path or an open binary file object (e.g. a member
    of the downloaded UCI zip, read without extracting it to disk).
    """
    with zipfile.ZipFile(xlsx_file) as zf:
        strings = _shared_strings(zf)
        sheets = _sheet_paths(zf)
        names = [sheet_name] if sheet_name else list(sheets)
        for name in names:
            with zf.open(sheets[name]) as f:
                for _, elem in iterparse(f, events=("end",)):
                    if elem.tag != f"{_NS}row":
                        continue
                    row: list = []
                    for cell in elem.iter(f"{_NS}c"):
                        idx = _col_index(cell.get("r"))
                        while len(row) < idx:
                            row.append(None)
                        cell_type = cell.get("t")
                        v = cell.find(f"{_NS}v")
                        if cell_type == "s" and v is not None:
                            row.append(strings[int(v.text)])
                        elif cell_type == "inlineStr":
                            row.append("".join(t.text or "" for t in cell.iter(f"{_NS}t")))
                        elif v is not None and v.text is not None:
                            try:
                                row.append(float(v.text))
                            except ValueError:
                                row.append(v.text)
                        else:
                            row.append(None)
                    elem.clear()
                    yield row


def sheet_names(xlsx_file) -> list[str]:
    with zipfile.ZipFile(xlsx_file) as zf:
        return list(_sheet_paths(zf))
