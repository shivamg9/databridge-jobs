"""Streaming readers, the header check, and the per-household decision in finish."""

import datetime as dt
import io
import json
from collections import namedtuple
from pathlib import Path

from openpyxl import Workbook

from databridge_tasks.ingest import _decide, check_rows
from databridge_tasks.readers import check_headers, file_rows, row_dict
from databridge_tasks.rules import load_rules
from databridge_tasks.rules.households import Repeat

NASSCO_RAW = json.loads((Path(__file__).parent / "data" / "nassco_mapping.json").read_text(encoding="utf-8"))
LIMITS = {"max_field_bytes": 1 << 20, "copy_chunk_bytes": 1 << 16}


def test_csv_rows_with_bom_quotes_and_line_numbers():
    data = "﻿a,b\r\n1,\"x, y\"\r\n\r\n2,z\r\n".encode()
    assert list(file_rows(io.BytesIO(data), "csv", **LIMITS)) == [(1, ["a", "b"]), (2, ["1", "x, y"]), (4, ["2", "z"])]


def test_csv_not_utf8_is_unreadable():
    import pytest

    from databridge_tasks.readers import FileUnreadable

    with pytest.raises(FileUnreadable):
        list(file_rows(io.BytesIO("a\n\xe9t\xe9\n".encode("latin-1")), "csv", **LIMITS))


def test_xlsx_rows_values_only_dates_and_numbers():
    wb = Workbook()
    ws = wb.active
    ws.append(["name", "born", "rooms", "f"])
    ws.append(["Ada", dt.datetime(1990, 1, 2), 3.0, "=1+1"])
    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    rows = list(file_rows(buf, "xlsx", **LIMITS))
    assert rows[0] == (1, ["name", "born", "rooms", "f"])
    assert rows[1][1][:3] == ["Ada", "1990-01-02", "3"]
    assert rows[1][1][3] == "=1+1"  # read as text, never evaluated; the formula rule refuses it


def test_header_check():
    hc = check_headers(["a", "b", "c"], ["a", "c", "x", "a"])
    assert hc.missing == ["b"] and hc.unexpected == ["x"] and hc.duplicated == ["a"] and not hc.ok
    assert check_headers(["a"], ["a", "extra"]).ok


def test_row_dict_pads_short_rows():
    assert row_dict(["a", "b", ""], ["1"]) == {"a": "1", "b": ""}


# ---- the household decision ---------------------------------------------------------------------------------------

Row = namedtuple("Row", "row_no serial status issues warnings record raw")


class FakeWriter:
    def __init__(self):
        self.households, self.members, self.rej_rows, self.rej_households = [], [], [], []


def counts():
    return dict.fromkeys(["households", "valid_households", "valid_members", "failed_rows", "duplicate_rows", "held_rows",
                          "held_households", "warnings"], 0)


def base(**over):
    row = {"nsr_household_serial": "H1", "household_address": "1 Road", "consent_to_share_data": "1", "state_id": "S",
           "state_name": "S", "lga_id": "L", "lga_name": "L", "ward": "W", "community": "C", "given_name": "Ada",
           "family_name": "Obi", "birth_date": "1980-01-01", "gender": "0", "relationship_to_head": "1",
           "has_valid_nin": "1", "nin_type": "1", "nin": "11111111111"}
    row.update(over)
    return row


def rows_for(raws, rules):
    out = check_rows(rules, "b1", list(enumerate(raws, start=2)), dt.date(2026, 12, 18))
    return [Row(o["row_no"], o["serial"], o["status"], o["issues"], o["warnings"], o["record"], raws[i]) for i, o in enumerate(out)]


def test_valid_household_is_staged_with_member_count():
    rules = load_rules(NASSCO_RAW)
    rows = rows_for([base(), base(given_name="Ben", relationship_to_head="3", nin="22222222222")], rules)
    w, c = FakeWriter(), counts()
    _decide(rules, "b1", "H1", rows, {}, True, w, c)
    assert c["valid_households"] == 1 and c["valid_members"] == 2 and not w.rej_rows
    assert w.households[0]["member_count"] == 2 and w.members[0]["record"]["member_count"] == 2


def test_one_failed_member_holds_the_whole_household_with_a_reason_per_row():
    rules = load_rules(NASSCO_RAW)
    rows = rows_for([base(), base(given_name="Ben", relationship_to_head="3", nin="123")], rules)
    w, c = FakeWriter(), counts()
    _decide(rules, "b1", "H1", rows, {}, True, w, c)
    assert not w.households and c["held_households"] == 1
    outcome = {r["row_no"]: (r["outcome"], r["issues"][0]["rule"]) for r in w.rej_rows}
    assert outcome == {2: ("HELD", "HOUSEHOLD_HELD"), 3: ("FAILED", "FIELD_VALIDATION_FAILED")}
    assert "row 3" in w.rej_rows[0]["issues"][0]["reason"]
    assert w.rej_households[0]["reason"] == "VALIDATION_FAILED"


def test_repeat_holds_household_by_default_and_points_to_first_row():
    rules = load_rules(NASSCO_RAW)
    rows = rows_for([base(), base()], rules)
    w, c = FakeWriter(), counts()
    _decide(rules, "b1", "H1", rows, {3: Repeat(3, 2, "nin", "Same nin as row 2")}, True, w, c)
    dup = [r for r in w.rej_rows if r["outcome"] == "DUPLICATE"][0]
    assert dup["duplicate_of_row"] == 2 and dup["issues"][0]["rule"] == "DUPLICATE_IN_FILE"
    assert w.rej_households[0]["reason"] == "DUPLICATE_IN_FILE" and c["held_households"] == 1


def test_repeat_with_drop_row_keeps_household():
    rules = load_rules(NASSCO_RAW)
    rows = rows_for([base(), base()], rules)
    w, c = FakeWriter(), counts()
    _decide(rules, "b1", "H1", rows, {3: Repeat(3, 2, "nin", "Same nin as row 2")}, False, w, c)
    assert c["valid_households"] == 1 and c["duplicate_rows"] == 1 and w.households[0]["member_count"] == 1


def test_household_rule_failure_gives_every_row_the_reason():
    rules = load_rules(NASSCO_RAW)
    rows = rows_for([base(relationship_to_head="3"), base(given_name="Ben", relationship_to_head="3", nin="22222222222")], rules)
    w, c = FakeWriter(), counts()
    _decide(rules, "b1", "H1", rows, {}, True, w, c)
    assert {r["issues"][0]["rule"] for r in w.rej_rows} == {"NO_HEAD"} and w.rej_households[0]["reason"] == "NO_HEAD"


def test_csv_through_the_checksum_stream_reads_every_byte():
    """land reads CSV through HashingStream: the text wrapper must accept it, and the rest is hashed afterwards."""
    import hashlib

    from databridge_tasks.ingest import HashingStream

    data = "﻿a,b\n1,x\n2,y\n".encode("utf-8")
    stream = HashingStream(io.BytesIO(data))
    assert [c for _, c in file_rows(stream, "csv", **LIMITS)] == [["a", "b"], ["1", "x"], ["2", "y"]]
    while stream.read(4):
        pass
    assert stream.sha.hexdigest() == hashlib.sha256(data).hexdigest()
