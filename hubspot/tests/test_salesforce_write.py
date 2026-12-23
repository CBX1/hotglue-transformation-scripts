import json
import sys
from pathlib import Path

import gluestick as gs
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from salesforce_handler import SalesforceHandler  # noqa: E402


def write(tmp_path, snapshots=None, **streams):
    for name in ("sync-output", "snapshots", "etl-output"):
        (tmp_path / name).mkdir(parents=True)
    for name, rows in streams.items():
        pd.DataFrame(rows).to_parquet(tmp_path / "sync-output" / f"{name}-20260101T000000.parquet")
    handler = SalesforceHandler(
        connector_id="salesforce", flow_id="crm", reader=gs.Reader(str(tmp_path / "sync-output")),
        mapping_for_flow=None, stream_name_mapping=None, input_dir=str(tmp_path / "sync-output"),
        snapshot_dir=str(snapshots or tmp_path / "snapshots"), output_dir=str(tmp_path / "etl-output"),
    )
    handler.handle_write()
    output = tmp_path / "etl-output" / "data.singer"
    if not output.exists():
        return {}
    messages = map(json.loads, output.read_text().splitlines())
    return {m["stream"]: m["record"] for m in messages if m["type"] == "RECORD"}


def test_write_preserves_remote_kind_and_only_sends_mapped_values(tmp_path):
    contact = dict(id="c", crmSystem="SALESFORCE", crmAssociationType="Contact", crmAssociationId="003000000000001",
                   FirstName="Avery", City="Oslo", Department="Sales", updatedBy="private")
    lead = dict(contact, id="l", crmAssociationType="Lead", crmAssociationId="00Q000000000002", accountId="a", Company="Different")
    account = dict(id="a", crmSystem="SALESFORCE", crmAssociationId="001000000000003", Name="Different", Website="example.org")
    result = write(tmp_path, contacts=[contact, lead], accounts=[account])
    assert result == {
        "Account": {"Id": account["crmAssociationId"], "externalId": "a", "Name": "Different"},
        "Contact": {"Id": contact["crmAssociationId"], "externalId": "c", "FirstName": "Avery",
                    "MailingCity": "Oslo", "Department": "Sales"},
        "Lead": {"Id": lead["crmAssociationId"], "externalId": "l", "FirstName": "Avery",
                 "City": "Oslo", "Company": "Different"},
    }


def test_unlinked_or_foreign_records_never_turn_into_creates(tmp_path):
    contact = dict(id="c", crmAssociationId="003000000000001", crmSystem="HUBSPOT", crmAssociationType="Contact", FirstName="Skip")
    assert write(tmp_path, contacts=[contact, dict(contact, crmSystem="SALESFORCE", crmAssociationId=None),
                                    dict(contact, crmSystem="SALESFORCE", crmAssociationType="Account")]) == {}


def test_missing_or_unknown_person_type_never_routes_by_prefix(tmp_path):
    row = dict(id="a", crmSystem="SALESFORCE", crmAssociationId="003000000000001", Title="No write")
    assert write(tmp_path / "absent", contacts=[row]) == {}
    assert write(tmp_path / "unknown", contacts=[
        row, dict(row, id="b", crmAssociationType="Account"), dict(row, id="c", crmAssociationType=""),
        dict(row, id="d", crmAssociationType="Lead", crmAssociationId=" "),
    ]) == {}


def test_conversion_routes_by_explicit_type_and_preserves_the_different_id(tmp_path):
    row = dict(id="same", crmSystem="SALESFORCE", crmAssociationType="Lead", crmAssociationId="xyz000000000001", Title="Rep")
    snapshots = tmp_path / "lead" / "snapshots"
    lead = write(tmp_path / "lead", snapshots=snapshots, contacts=[row])
    assert lead == {"Lead": {"externalId": "same", "Id": "xyz000000000001", "Title": "Rep"}}
    converted = dict(row, crmAssociationId="abc000000000002", crmAssociationType="Contact")
    contact = write(tmp_path / "contact", snapshots=snapshots, contacts=[converted])
    assert contact == {"Contact": {"externalId": "same", "Id": "abc000000000002", "Title": "Rep"}}


def test_linked_updates_respect_successful_snapshots(tmp_path, monkeypatch):
    row = dict(id="c", crmSystem="SALESFORCE", crmAssociationType="Contact", crmAssociationId="003000000000001", Title="Director")
    monkeypatch.setattr(SalesforceHandler, "read_snapshot", lambda *_: pd.DataFrame([{"InputId": "c"}]))
    monkeypatch.setattr(gs, "drop_redundant", lambda frame, *a, **kw: frame.iloc[:0])
    assert write(tmp_path, contacts=[row]) == {}


def test_linked_updates_resend_changed_content(tmp_path, monkeypatch):
    row = dict(id="c", crmSystem="SALESFORCE", crmAssociationType="Contact", crmAssociationId="003000000000001", Title="Director")
    monkeypatch.setattr(SalesforceHandler, "read_snapshot", lambda *_: pd.DataFrame([{"InputId": "c"}]))
    assert write(tmp_path, contacts=[row])["Contact"]["Title"] == "Director"


def test_blank_snapshot_ids_are_skipped(tmp_path):
    row = dict(id="  ", crmSystem="SALESFORCE", crmAssociationType="Contact", crmAssociationId="003000000000001", Title="Director")
    assert write(tmp_path, contacts=[row]) == {}


def test_linked_edits_wait_for_their_own_successful_target_run(tmp_path, monkeypatch):
    row = dict(id="c", crmSystem="SALESFORCE", crmAssociationType="Contact", crmAssociationId="003000000000001", Title="Director")
    snapshots = tmp_path / "first" / "snapshots"

    def run(job, title):
        monkeypatch.setenv("JOB_ID", job)
        return write(tmp_path / job, snapshots=snapshots, contacts=[dict(row, Title=title)])

    def success(*jobs):
        pd.DataFrame([{"InputId": "c", "RemoteId": row["crmAssociationId"], "JobIds": json.dumps(jobs) if jobs else None}]).to_csv(
            snapshots / "Contact_crm.snapshot.csv", index=False
        )

    assert run("first", "Director")["Contact"]["Title"] == "Director"
    success("first")
    assert run("same", "Director") == {}
    assert run("edit", "Manager")["Contact"]["Title"] == "Manager"
    # No acknowledgement for the edit, even though the first write succeeded.
    assert run("retry", "Manager")["Contact"]["Title"] == "Manager"
    success("first", "retry-later")
    assert run("again", "Manager")["Contact"]["Title"] == "Manager"
    success("first", "again")
    assert run("last", "Manager") == {}
    assert run("next", "VP")["Contact"]["Title"] == "VP"
    success()
    assert run("missing", "VP")["Contact"]["Title"] == "VP"
