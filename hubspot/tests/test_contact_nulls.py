import json
import os
import sys

import pandas as pd
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from hubspot_handler import HubSpotHandler
from utils import append_singer_records


def wrap(mapping, **properties):
    handler = HubSpotHandler.__new__(HubSpotHandler)
    handler.mapping_for_flow = {"contacts/contacts": mapping}
    contacts = pd.DataFrame([{
        "id": "1", "email": "test@example.org", "jobtitle": None,
        "unused": float("nan"), "hs_email_hard_bounce_reason": None,
        "hs_email_bounce": 1, "empty": "", "flag": False, "count": 0,
        "nested": {"items": [None]}, **properties,
    }])
    return handler._wrap_records_with_metadata(contacts, "contacts").iloc[0]["data"]


def test_only_unmapped_contact_nulls_are_removed():
    data = wrap({"title": "jobtitle"})
    assert "unused" not in data
    assert data["jobtitle"] is None
    assert data["hs_email_hard_bounce_reason"] is None
    assert data["hs_email_bounce"] == 1
    assert data["empty"] == ""
    assert data["flag"] is False
    assert data["count"] == 0
    assert data["nested"] == {"items": [None]}


@pytest.mark.parametrize("mapping", [{}, {"title": ["jobtitle"]}])
def test_unknown_mapping_preserves_nulls(mapping):
    assert wrap(mapping)["unused"] is None


def test_preserves_null_inputs_and_outputs_of_contact_enrichment():
    fields = {
        "associatedcompanyid", "accountId", "hubspot_owner_id", "crmOwnerName",
        "crmOwnerEmail", "_hg_list_memberships", "crmListMembershipDetails", "customBounce",
    }
    data = wrap({"title": "jobtitle"}, **dict.fromkeys(fields))
    for field in fields:
        assert data[field] is None


def test_singer_records_use_compact_json(tmp_path):
    frame = pd.DataFrame([{"data": {"name": "A B", "title": None}}])
    append_singer_records(frame, "contacts", str(tmp_path), first_chunk=True)
    _, record = (tmp_path / "data.singer").read_text().splitlines()
    assert json.loads(record)["record"]["data"] == {"name": "A B", "title": None}
    assert record == json.dumps(json.loads(record), separators=(",", ":"))
