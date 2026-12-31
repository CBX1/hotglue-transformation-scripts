import json
import sys
from pathlib import Path

import gluestick as gs
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from salesforce_handler import SalesforceHandler  # noqa: E402


def read(tmp_path, streams, mapping=None, snapshots=None):
    for sub in ("sync-output", "snapshots", "etl-output"):
        (tmp_path / sub).mkdir(parents=True)
    for name, rows in streams.items():
        pd.DataFrame(rows).to_parquet(tmp_path / "sync-output" / f"{name}-20260101T000000.parquet")
    handler = SalesforceHandler(
        connector_id="salesforce", flow_id="crm", reader=gs.Reader(str(tmp_path / "sync-output")),
        mapping_for_flow=mapping, stream_name_mapping=None, input_dir=str(tmp_path / "sync-output"),
        snapshot_dir=str(snapshots or tmp_path / "snapshots"), output_dir=str(tmp_path / "etl-output"),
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


def test_nullable_website_does_not_create_a_shared_placeholder_domain(tmp_path):
    accounts = pd.DataFrame({"Id": ["001A", "001B"], "Website": pd.Series([pd.NA, "example.org"], dtype="string")})
    rows = read(tmp_path, {"Account": accounts})
    assert [row["lookupKey"] for _, row in rows] == ["example.org"]


def test_conversion_keeps_the_contact_and_the_former_lead_id(tmp_path):
    lead = dict(LEAD, IsConverted=True, ConvertedContactId="003C", HasOptedOutOfEmail=True)
    rows = read(tmp_path, {"Lead": [lead], "Contact": [CONTACT]})
    assert len(rows) == 1
    person = rows[0][1]
    assert person["lookupKey"] == CONTACT["Email"]
    assert person["sourceRecordId"] == "003C"
    assert person["data"]["salesforceLeadIds"] == ["00QL"]
    assert person["data"]["HasOptedOutOfEmail"] is True


def test_unrelated_same_email_never_picks_a_winner(tmp_path):
    other = dict(CONTACT, Id="003D", Email="unrelated@example.org")
    rows = read(tmp_path, {"Lead": [dict(LEAD, Email=" Avery@EXAMPLE.org ")], "Contact": [CONTACT, other]})
    records = {row["lookupKey"]: row["data"] for _, row in rows}
    assert set(records) == {"003C", "00QL", "unrelated@example.org"}
    assert records["003C"]["salesforceIdentityConflict"]
    assert records["00QL"]["salesforceIdentityConflict"]
    assert "salesforceIdentityConflict" not in records["unrelated@example.org"]


def test_conversion_delta_keeps_the_link_without_claiming_contact_fields(tmp_path):
    rows = read(tmp_path, {"Lead": [dict(LEAD, IsConverted=True, ConvertedContactId="003C")]})
    assert rows[0][1]["data"]["ConvertedContactId"] == "003C"
    assert rows[0][1]["data"]["salesforceObject"] == "Lead"


def test_text_false_does_not_delete_or_convert_a_lead(tmp_path):
    rows = read(tmp_path, {"Lead": [dict(LEAD, IsDeleted="false", IsConverted="false")]})
    assert rows[0][1]["sourceRecordId"] == "00QL"


def test_explicit_selection_keeps_unselected_leads_out(tmp_path):
    rows = read(tmp_path, {"Contact": [CONTACT], "Lead": [LEAD]}, {"contacts/Contact": {}})
    assert [row["sourceRecordId"] for _, row in rows] == ["003C"]


def test_deleted_lead_does_not_change_contact_schema(tmp_path):
    rows = read(tmp_path, {"Contact": [CONTACT], "Lead": [dict(LEAD, IsDeleted=True)]})
    messages = (tmp_path / "etl-output" / "data.singer").read_text().splitlines()
    schema = next(msg["schema"] for msg in map(json.loads, messages) if msg["type"] == "SCHEMA")
    assert set(schema["properties"]) == set(rows[0][1])


def test_missing_id_never_links_an_unconverted_lead(tmp_path):
    with pytest.raises(ValueError, match="missing Id"):
        read(tmp_path, {"Contact": [dict(CONTACT, Id=None)], "Lead": [LEAD]})


def test_missing_conversion_link_is_rejected(tmp_path):
    with pytest.raises(ValueError, match="missing ConvertedContactId"):
        read(tmp_path, {"Lead": [dict(LEAD, IsConverted=True)]})


@pytest.mark.parametrize("link", [None, "", "   "])
def test_unlinked_conversion_is_reported_by_id_without_blocking_its_old_email(tmp_path, caplog, link):
    orphan = dict(LEAD, Email=CONTACT["Email"], IsConverted=True, ConvertedContactId=link,
                  HasOptedOutOfEmail=True)
    valid = dict(LEAD, Id="00QM", IsConverted=True, ConvertedContactId=CONTACT["Id"])
    rows = read(tmp_path, {"Contact": [CONTACT], "Lead": [orphan, valid, dict(LEAD, Id="00QN")]})
    people = {r["lookupKey"]: r for _, r in rows}
    assert set(people) == {CONTACT["Email"], "00QL", LEAD["Email"]}
    assert people["00QL"]["sourceRecordId"] == "00QL"
    assert people["00QL"]["data"]["salesforceIdentityConflict"] is True
    assert people["00QL"]["data"]["HasOptedOutOfEmail"] is True
    contact = people[CONTACT["Email"]]["data"]
    assert contact["salesforceLeadIds"] == ["00QM"]
    assert not contact.get("HasOptedOutOfEmail")
    assert "1 converted Lead" in caplog.text
    assert CONTACT["Email"] not in caplog.text


def test_all_null_conversion_links_still_report_each_lead(tmp_path):
    first = dict(LEAD, IsConverted="true", ConvertedContactId=None)
    rows = read(tmp_path, {"Lead": [first, dict(first, Id="00QM")]})
    assert {row["lookupKey"] for _, row in rows} == {"00QL", "00QM"}
    assert all(row["data"]["salesforceIdentityConflict"] for _, row in rows)


def test_unlinked_conversion_cannot_send_a_blank_lookup_key(tmp_path):
    with pytest.raises(ValueError, match="missing Id"):
        read(tmp_path, {"Lead": [dict(LEAD, Id="  ", IsConverted=True, ConvertedContactId=None)]})


@pytest.mark.parametrize("include_contact", [True, False])
def test_converted_leads_share_aliases_and_opt_out(tmp_path, include_contact):
    first = dict(LEAD, IsConverted=True, ConvertedContactId="003C", HasOptedOutOfEmail=False)
    second = dict(first, Id="00QM", HasOptedOutOfEmail=True)
    streams = {"Lead": [first, second, first]}
    if include_contact:
        streams["Contact"] = [CONTACT]
    rows = read(tmp_path, streams)
    assert len(rows) == 1
    record = rows[0][1]
    assert record["sourceRecordId"] == ("003C" if include_contact else "00QL")
    assert record["data"]["salesforceLeadIds"] == ["00QL", "00QM"]
    assert record["data"]["HasOptedOutOfEmail"] is True


def test_lead_claimed_by_different_contacts_is_flagged_before_target_batching(tmp_path):
    first = dict(LEAD, IsConverted=True, ConvertedContactId="003C")
    second = dict(first, ConvertedContactId="003D")
    other = dict(CONTACT, Id="003D", Email="other@example.org")
    rows = read(tmp_path, {"Lead": [first, second], "Contact": [CONTACT, other]})
    assert len(rows) == 2
    assert all(row["data"]["salesforceIdentityConflict"] for _, row in rows)


@pytest.mark.parametrize("linked_first", [True, False])
def test_singer_keeps_identity_fields_after_the_first_row(tmp_path, linked_first):
    converted = dict(LEAD, IsConverted=True, ConvertedContactId="003C", HasOptedOutOfEmail=True)
    unrelated = dict(CONTACT, Id="003D", Email="duplicate@example.org")
    duplicate = dict(LEAD, Id="00QD", Email=unrelated["Email"])
    contacts = [CONTACT, unrelated] if linked_first else [unrelated, CONTACT]
    rows = read(tmp_path, {"Contact": contacts, "Lead": [converted, duplicate]})
    people = {row["sourceRecordId"]: row["data"] for _, row in rows}
    assert people["003C"]["salesforceLeadIds"] == ["00QL"]
    assert people["003C"]["HasOptedOutOfEmail"] is True
    assert people["003D"]["salesforceIdentityConflict"] is True
    assert people["00QD"]["salesforceIdentityConflict"] is True
    assert people["00QD"]["Company"] == "Example"


OPPORTUNITY = {
    "Id": "006A", "Name": "Renewal", "StageName": "Prospecting", "AccountId": "001A",
    "IsClosed": False, "IsWon": False, "IsDeleted": False, "CloseDate": "2027-01-12",
    "Amount": 1250.50, "NextStep": "Demo",
}
ROLE = {"Id": "00KA", "OpportunityId": "006A", "ContactId": "003C", "IsPrimary": True, "Role": "Buyer"}


def test_deals_and_roles_follow_their_endpoints_in_singer(tmp_path):
    rows = read(tmp_path, {
        "OpportunityContactRole": [ROLE], "Opportunity": [OPPORTUNITY], "Contact": [CONTACT],
        "Account": [{"Id": "001A", "Website": "https://example.org"}],
    })
    assert [stream for stream, _ in rows] == [
        "accounts", "contacts", "deals", "associations_deals_companies", "associations_deals_contacts"
    ]
    deal, company, contact = [row for _, row in rows[2:]]
    assert deal["lookupKey"] == deal["sourceRecordId"] == "006A"
    assert deal["data"]["Amount"] == 1250.50
    assert deal["data"]["IsLost"] is False
    assert deal["data"]["NextStep"] == "Demo"
    for link, endpoint in [(company, "001A"), (contact, "003C")]:
        assert link["lookupKey"] == link["data"]["lookupKey"] == link["sourceRecordId"]
        assert link["data"]["from_id"] == "006A" and link["data"]["to_id"] == endpoint
        assert link["data"]["isPrimary"] is True
        assert link["data"]["source"] == link["source"] == "SALESFORCE"
    assert company["lookupKey"] == "salesforce:account:006A"
    assert contact["lookupKey"] == "salesforce:role:00KA"
    assert contact["data"]["roleLabel"] == "Buyer"


def test_deal_stage_flags_and_deletions_are_preserved(tmp_path):
    rows = read(tmp_path, {"Opportunity": [
        dict(OPPORTUNITY, IsClosed="true", IsWon="false", IsDeleted="false"),
        dict(OPPORTUNITY, Id="006B", IsClosed="true", IsWon="true", IsDeleted="true"),
    ]})
    lost, won = [row["data"] for stream, row in rows if stream == "deals"]
    assert lost["IsLost"] is True and lost["IsDeleted"] is False
    assert won["IsLost"] is False and won["IsWon"] is True and won["IsDeleted"] is True


def test_role_delta_preserves_unrelated_roles_and_reports_explicit_removals(tmp_path):
    rows = read(tmp_path, {"OpportunityContactRole": [
        dict(ROLE, IsDeleted="false", IsPrimary="false"),
        {"Id": "00KB", "IsDeleted": "true"},
    ]})
    assert [stream for stream, _ in rows] == ["associations_deals_contacts"] * 2
    assert rows[0][1]["data"]["isPrimary"] is False
    assert rows[1][1]["lookupKey"] == "salesforce:role:00KB"
    assert rows[1][1]["data"]["IsDeleted"] is True


def test_account_changes_keep_the_same_link_key_and_explicit_null_detaches(tmp_path):
    for index, account in enumerate(["001A", "001B", None]):
        folder = tmp_path / str(index)
        folder.mkdir()
        rows = read(folder, {"Opportunity": [dict(OPPORTUNITY, AccountId=account)]})
        assert rows[1][1]["lookupKey"] == "salesforce:account:006A"
        assert rows[1][1]["data"]["IsDeleted"] is (account is None)


def test_missing_account_column_never_erases_an_existing_link(tmp_path):
    rows = read(tmp_path, {"Opportunity": [{"Id": "006A", "Name": "Partial"}]})
    assert [stream for stream, _ in rows] == ["deals"]
    assert rows[0][1]["data"].get("IsLost") is None


def test_role_and_opportunity_respect_the_selected_streams(tmp_path):
    rows = read(tmp_path, {"Opportunity": [OPPORTUNITY], "OpportunityContactRole": [ROLE]},
                {"deals/Opportunity": {}})
    assert [stream for stream, _ in rows] == ["deals", "associations_deals_companies"]


@pytest.mark.parametrize("stream, row", [
    ("Opportunity", {"Id": ""}), ("OpportunityContactRole", dict(ROLE, ContactId=None)),
    ("OpportunityContactRole", dict(ROLE, OpportunityId=" ")),
])
def test_missing_salesforce_ids_fail_before_creating_broken_links(tmp_path, stream, row):
    with pytest.raises(ValueError, match="missing"):
        read(tmp_path, {stream: [row]})


@pytest.mark.parametrize("deleted_first", [True, False])
def test_mixed_role_deletions_and_rows_without_deleted_flag(tmp_path, deleted_first):
    records = [{"Id": "00KB", "IsDeleted": True}, ROLE]
    rows = read(tmp_path, {"OpportunityContactRole": records if deleted_first else records[::-1]})
    links = {row["lookupKey"]: row["data"] for _, row in rows}
    assert links["salesforce:role:00KB"]["IsDeleted"] is True
    assert links["salesforce:role:00KA"]["to_id"] == "003C"
    assert links["salesforce:role:00KA"]["IsDeleted"] is False


def test_existing_person_mapping_does_not_hide_newly_enabled_opportunities(tmp_path):
    rows = read(tmp_path, {"Opportunity": [OPPORTUNITY], "OpportunityContactRole": [ROLE], "Lead": [LEAD]},
                {"accounts/Account": {}, "contacts/Contact": {}})
    assert [stream for stream, _ in rows] == ["deals", "associations_deals_companies", "associations_deals_contacts"]


def test_same_account_different_opportunities_keep_latest_version_per_opportunity(tmp_path):
    rows = read(tmp_path, {"Opportunity": [
        dict(OPPORTUNITY, SystemModstamp="2026-10-22", Amount=2400),
        dict(OPPORTUNITY, Id="006B", SystemModstamp="2026-10-21"),
        dict(OPPORTUNITY, SystemModstamp="2026-10-20"),
    ]})
    assert {row["lookupKey"]: row["data"]["Amount"] for stream, row in rows if stream == "deals"} == {
        "006A": 2400, "006B": 1250.50
    }
    assert {row["lookupKey"] for stream, row in rows if stream == "associations_deals_companies"} == {
        "salesforce:account:006A", "salesforce:account:006B"
    }


def test_close_date_and_salesforce_timestamp_formats(tmp_path):
    from datetime import date
    record = dict(OPPORTUNITY, CloseDate=date(2027, 1, 12), CreatedDate="2026-10-20T12:30:00.000+0000",
                  LastModifiedDate=pd.Timestamp("2026-10-21T12:30:00Z"))
    data = read(tmp_path, {"Opportunity": [record]})[0][1]["data"]
    assert data["CloseDate"] == "2027-01-12"
    assert data["CreatedDate"] == "2026-10-20T12:30:00.000+00:00"
    assert data["LastModifiedDate"] == "2026-10-21T12:30:00+00:00"


def test_deal_owner_is_resolved_across_deltas_without_copying_unrelated_user_fields(tmp_path):
    owner = {"Id": "005A", "Email": "jo@example.org", "Name": "Jo", "Phone": "private"}
    opportunity = dict(OPPORTUNITY, OwnerId="005A")
    first = read(tmp_path, {"Opportunity": [opportunity], "User": [owner]})
    assert first[0][1]["data"]["crmOwnerName"] == "Jo"
    assert "Phone" not in first[0][1]["data"]
    update = read(tmp_path / "next", {"Opportunity": [dict(opportunity, Amount=350)]}, snapshots=tmp_path / "snapshots")
    assert update[0][1]["data"]["crmOwnerEmail"] == owner["Email"]


@pytest.mark.parametrize("dated, expected", [(False, "125"), (True, "100")])
def test_deal_currency_uses_the_exchange_rate_at_close_when_available(tmp_path, dated, expected):
    inputs = {
        "Opportunity": [dict(OPPORTUNITY, Amount=100, CurrencyIsoCode="EUR", CloseDate="2026-09-01")],
        "CurrencyType": [{"Id": "01LA", "IsoCode": "EUR", "ConversionRate": 0.8, "IsCorporate": False}],
    }
    if dated:
        inputs["DatedConversionRate"] = [
            {"Id": "04TA", "IsoCode": "EUR", "ConversionRate": 0.7, "StartDate": "2026-01-01", "NextStartDate": "2026-09-01"},
            {"Id": "04TB", "IsoCode": "EUR", "ConversionRate": 1, "StartDate": "2026-09-01", "NextStartDate": None},
        ]
    data = read(tmp_path, inputs)[0][1]["data"]
    assert data["Amount"] == 100
    assert data["AmountInCompanyCurrency"] == expected


def test_unavailable_currency_rate_cannot_corrupt_totals(tmp_path):
    with pytest.raises(ValueError, match="conversion rate"):
        read(tmp_path, {"Opportunity": [dict(OPPORTUNITY, Amount=100, CurrencyIsoCode="EUR")]})
