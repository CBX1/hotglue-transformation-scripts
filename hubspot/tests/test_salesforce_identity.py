import json
import sys
from pathlib import Path

import gluestick as gs
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from salesforce_handler import SalesforceHandler  # noqa: E402


def read(tmp_path, streams):
    for sub in ("sync-output", "snapshots", "etl-output"):
        (tmp_path / sub).mkdir()
    for name, rows in streams.items():
        pd.DataFrame(rows).to_parquet(tmp_path / "sync-output" / f"{name}-20260101T000000.parquet")
    handler = SalesforceHandler(
        connector_id="salesforce", flow_id="crm", reader=gs.Reader(str(tmp_path / "sync-output")),
        mapping_for_flow=None, stream_name_mapping=None, input_dir=str(tmp_path / "sync-output"),
        snapshot_dir=str(tmp_path / "snapshots"), output_dir=str(tmp_path / "etl-output"),
    )
    handler.handle_read()
    messages = map(json.loads, (tmp_path / "etl-output" / "data.singer").read_text().splitlines())
    return [(msg["stream"], msg["record"]) for msg in messages if msg["type"] == "RECORD"]


CONTACT = {"Id": "003C", "Email": "avery@example.org", "AccountId": "001A", "FirstName": "Avery"}
LEAD = {"Id": "00QL", "Email": "lead@example.org", "Company": "Example", "IsConverted": False}


def test_read_without_manual_config_preserves_both_person_types(tmp_path):
    rows = read(tmp_path, {"Lead": [LEAD], "Contact": [CONTACT],
                           "Account": [{"Id": "001A", "Website": "https://www.Example.org/path"}]})
    assert [stream for stream, _ in rows] == ["accounts", "contacts", "contacts"]
    assert rows[0][1]["lookupKey"] == "example.org"
    people = {r["sourceRecordId"]: r["data"] for _, r in rows[1:]}
    assert people["003C"]["AccountId"] == "001A"
    assert people["003C"]["salesforceObject"] == "Contact"
    assert people["00QL"]["salesforceObject"] == "Lead"
    assert all(r["source"] == "SALESFORCE" for _, r in rows)


def test_conversion_keeps_the_contact_and_the_former_lead_id(tmp_path):
    lead = dict(LEAD, IsConverted=True, ConvertedContactId="003C", HasOptedOutOfEmail=True)
    rows = read(tmp_path, {"Lead": [lead], "Contact": [CONTACT]})
    assert len(rows) == 1
    person = rows[0][1]
    assert person["lookupKey"] == CONTACT["Email"]
    assert person["sourceRecordId"] == "003C"
    assert person["data"]["salesforceLeadId"] == "00QL"
    assert person["data"]["HasOptedOutOfEmail"] is True


def test_unrelated_same_email_never_picks_a_winner(tmp_path):
    with pytest.raises(ValueError, match="ambiguous"):
        read(tmp_path, {"Lead": [dict(LEAD, Email=" Avery@EXAMPLE.org ")], "Contact": [CONTACT]})


def test_conversion_delta_keeps_the_link_without_claiming_contact_fields(tmp_path):
    rows = read(tmp_path, {"Lead": [dict(LEAD, IsConverted=True, ConvertedContactId="003C")]})
    assert rows[0][1]["data"]["ConvertedContactId"] == "003C"
    assert rows[0][1]["data"]["salesforceObject"] == "Lead"


def test_text_false_does_not_delete_or_convert_a_lead(tmp_path):
    rows = read(tmp_path, {"Lead": [dict(LEAD, IsDeleted="false", IsConverted="false")]})
    assert rows[0][1]["sourceRecordId"] == "00QL"
