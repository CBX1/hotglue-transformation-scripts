"""The HubSpot ETL runs from constants, not the tenant-config hotglue_mapping block.

The backend's TenantEnrichmentMapping is the only field mapping, so a tenant without
a block must sync like any other, and outbound accounts flow only when the tap sends
account records (it does so only for tenants with an ACCOUNT egestion mapping).
"""

import json
import os
import sys

import gluestick as gs
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from hubspot_handler import HubSpotHandler  # noqa: E402


def _run(tmp_path, job_type, streams, mapping_for_flow=None, stream_name_mapping=None):
    for sub in ("sync-output", "snapshots", "etl-output"):
        (tmp_path / sub).mkdir()
    for name, rows in streams.items():
        pd.DataFrame(rows).to_parquet(tmp_path / "sync-output" / f"{name}-20260101T000000.parquet")
    handler = HubSpotHandler(
        connector_id="hubspot",
        flow_id="AJ3x0LMYI",
        reader=gs.Reader(str(tmp_path / "sync-output")),
        mapping_for_flow=mapping_for_flow,
        stream_name_mapping=stream_name_mapping,
        input_dir=str(tmp_path / "sync-output"),
        snapshot_dir=str(tmp_path / "snapshots"),
        output_dir=str(tmp_path / "etl-output"),
        target_config={},
    )
    if job_type == "read":
        handler.handle_read()
    else:
        handler.handle_write()
    out = tmp_path / "etl-output" / "data.singer"
    if not out.exists():
        return {}
    counts = {}
    for line in out.read_text().splitlines():
        message = json.loads(line)
        if message["type"] == "RECORD":
            counts[message["stream"]] = counts.get(message["stream"], 0) + 1
    return counts


CONTACT = {"id": "1", "email": "a@example.org", "firstname": "A"}
ACCOUNT = {"id": "acc-1", "name": "Acme", "domain": "acme.example"}


def test_read_without_block_sends_companies_contacts_and_deals(tmp_path):
    counts = _run(tmp_path, "read", {
        "companies": [{"id": "c1", "domain": "acme.example", "name": "Acme"}],
        "contacts": [CONTACT],
        "deals": [{"id": "d1", "dealname": "Deal"}],
    })
    assert counts == {"accounts": 1, "contacts": 1, "deals": 1}


def test_read_ignores_stream_renames_in_block(tmp_path):
    counts = _run(
        tmp_path, "read",
        {"companies": [{"id": "c1", "domain": "acme.example"}]},
        mapping_for_flow={"organisations/companies": {}},
        stream_name_mapping={"organisations": "companies"},
    )
    assert counts == {"accounts": 1}


def test_write_without_block_pushes_contacts(tmp_path):
    assert _run(tmp_path, "write", {"contacts": [CONTACT]}) == {"contacts": 1}


def test_write_with_empty_accounts_stream_pushes_no_companies(tmp_path):
    # The tap yields no account records without an ACCOUNT egestion mapping, so no
    # company may reach HubSpot for a tenant that does not push accounts today.
    empty = pd.DataFrame(columns=["id", "name"]).astype(str)
    assert _run(tmp_path, "write", {"contacts": [CONTACT], "accounts": empty}) == {"contacts": 1}


def test_write_with_account_records_pushes_companies(tmp_path):
    counts = _run(tmp_path, "write", {"contacts": [CONTACT], "accounts": [ACCOUNT]})
    assert counts == {"contacts": 1, "companies": 1}
