import json
import sys
from pathlib import Path
from urllib.parse import urlsplit

import pytest
import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl
import hubspot_list_sync_handler as sync
import salesforce_segment_sync as sf
from salesforce_handler import SalesforceHandler

HOST = "tenant.my.salesforce.com"
CAMPAIGN = "spring"
ACCOUNTS = CAMPAIGN + ":Account"
VIEWS = {"contacts": "Contact", "leads": "Lead", "accounts": "Account"}


def _page(rows):
    return {"records": rows, "totalSize": len(rows), "done": True}


class Org:
    def __init__(self):
        self.campaigns = [{"Id": CAMPAIGN, "Name": "Spring", "NumberOfContacts": 1, "NumberOfLeads": 1}]
        self.members = [{"LeadId": "lead"}, {"ContactId": "person"}, {"AccountId": "company"}]
        self.views = VIEWS.copy()
        self.fields = ["AccountId", "ContactId", "LeadId"]
        self.calls = 0
        self.queries = []
        self.converted = []
        self.lead_view = [{"Id": "Lead1"}]
        self.pages = {}

    def get(self, path, query=None):
        if path == "sobjects/CampaignMember/describe":
            return {"fields": [{"name": name} for name in self.fields]}
        if path.startswith("sobjects/"):
            _, kind, _, view, _ = path.split("/")
            assert self.views[view] == kind
            return {"query": f"SELECT Name, Email FROM {kind} WHERE Name != null ORDER BY Name"}
        if path in self.pages:
            return self.pages[path]
        assert path in {"query", "queryAll"}
        self.queries.append(query)
        if " FROM CampaignMember" in query:
            if "GROUP BY" in query:
                group = {"CampaignId": CAMPAIGN, "size": len(self.members)}
                if "COUNT(AccountId)" in query:
                    group["accounts"] = sum(bool(r.get("AccountId")) for r in self.members)
                return _page([group])
            if "SELECT AccountId" in query:
                return _page([row for row in self.members if row.get("AccountId")])
            return _page([r for r in self.members if r.get("ContactId") or r.get("LeadId")])
        if " FROM Campaign" in query:
            return _page(self.campaigns)
        if " FROM ListView" in query:
            assert "IsSoqlCompatible" in query
            return _page([{"Id": k, "Name": "My " + v, "SobjectType": v} for k, v in self.views.items()])
        if " FROM Lead WHERE Name " in query and not query.startswith("SELECT COUNT"):
            assert query.startswith("SELECT Id, ConvertedContactId FROM Lead")
            return _page(self.lead_view)
        if "ConvertedContactId" in query:
            return _page(self.converted)
        if query.startswith("SELECT COUNT() FROM "):
            assert query.endswith("WHERE Name != null")
            return {"records": [], "totalSize": 2450, "done": True}
        assert query.startswith("SELECT Id FROM ") and "WHERE Name != null ORDER BY Name" in query
        return _page([{"Id": query.split()[3] + "1"}])


@pytest.fixture()
def org(tmp_path, monkeypatch):
    monkeypatch.setenv("ROOT_DIR", str(tmp_path))
    monkeypatch.setenv("JOB_ID", "job")
    monkeypatch.setenv("LIST_SYNC_FLOW_IDS", "LKILIiNQo")
    monkeypatch.setattr(sync, "TAP_RUN_CONFIG_PATH", str(tmp_path / "run.json"))
    (tmp_path / "source-config.json").write_text(json.dumps({
        "instance_url": "https://" + HOST, "access_token": "fresh", "connection_org_id": "organization"
    }))
    org = Org()

    def get(session, url, params, **kwargs):
        org.calls += 1
        data = org.get(urlsplit(url).path.removeprefix(sf.API), params and params["q"])
        if isinstance(data, requests.Response):
            return data
        response = requests.Response()
        response.status_code = 200
        response._content = json.dumps(data).encode()
        return response

    monkeypatch.setattr(requests.Session, "get", get)
    return org


def run(tmp_path, requested=None, **tenant):
    if requested is not None:
        (tmp_path / "run.json").write_text(json.dumps({
            "cbx1_requested_segment_ids": requested, "cbx1_requested_source_account_id": "organization",
            "access_token": "expired",
        }))
    (tmp_path / "tenant-config.json").write_text(json.dumps(tenant))
    handler = etl._get_handler("salesforce", "LKILIiNQo", None, None, None, {})
    handler.snapshot_dir = str(tmp_path / "snapshots")
    handler.output_dir = str(tmp_path / "output")
    Path(handler.output_dir).mkdir(exist_ok=True)
    output = Path(handler.output_dir) / "data.singer"
    output.unlink(missing_ok=True)
    handler.handle_read()
    rows = [json.loads(line) for line in output.read_text().splitlines()]
    records = [(m["stream"], m["record"]) for m in rows if m["type"] == "RECORD"]
    assert all(record["source"] == "SALESFORCE" for _, record in records)
    assert records[0][0] == sync.SEGMENTS_STREAM
    return records[0][1]["data"], [(s, r["lookupKey"], r["data"]) for s, r in records[1:]]


def test_shared_segment_flow_selects_its_connector_and_does_not_change_crm_dispatch(monkeypatch):
    monkeypatch.setenv("LIST_SYNC_FLOW_IDS", "LKILIiNQo")
    assert isinstance(etl._get_handler("salesforce", "AJ3x0LMYI", None, None, None, {}), SalesforceHandler)
    assert isinstance(etl._get_handler("hubspot", "LKILIiNQo", None, None, None, {}), sync.HubSpotListSyncHandler)
    with pytest.raises(NotImplementedError):
        etl._get_handler("salesforce", "LKILIiNQo", None, None, None, {}).handle_write()


def test_inventory_contains_both_campaign_audiences_and_three_view_types(org, tmp_path):
    inventory, records = run(tmp_path, cbx1_full_resync_list_ids=[CAMPAIGN])
    assert set(inventory["allListIds"]) == {CAMPAIGN, ACCOUNTS, *VIEWS}
    sources = {row["sourceSegmentId"]: (row["sourceListType"], row["objectTypeId"]) for row in inventory["lists"]}
    assert sources == {CAMPAIGN: ("Campaign", "Contact"), ACCOUNTS: ("Campaign", "Account"),
                       **{k: ("ListView", v) for k, v in VIEWS.items()}}
    assert not records
    assert all("snapshotMemberSetFingerprint" not in row for row in inventory["lists"])


def test_rename_changes_only_links_and_relink_isolates_members_and_cached_counts(org, tmp_path):
    config = tmp_path / "source-config.json"
    scope = {"cbx1_salesforce_segment_ids_organization": [CAMPAIGN]}
    inventory, full = run(tmp_path, **scope)
    assert inventory["sourceAccountId"] == full[0][2]["sourceAccountId"] == "organization"
    assert inventory["sourceHost"] == HOST

    renamed = "renamed.develop.my.salesforce.com"
    fields = json.loads(config.read_text())
    fields["instance_url"] = "https://" + renamed
    config.write_text(json.dumps(fields))
    org.queries.clear()
    inventory, unchanged = run(tmp_path, **scope)
    assert inventory["sourceAccountId"] == "organization"
    assert inventory["sourceHost"] == renamed
    assert not unchanged
    assert not any(query.startswith("SELECT COUNT()") for query in org.queries)

    org.members.append({"ContactId": "new"})
    _, changes = run(tmp_path, **scope)
    assert changes[0][0] == sync.MEMBERSHIP_CHANGES_STREAM
    assert changes[0][2]["sourceAccountId"] == "organization"

    fields["connection_org_id"] = "other"
    config.write_text(json.dumps(fields))
    org.queries.clear()
    _, stale = run(tmp_path, **scope)
    assert not stale
    assert sum(query.startswith("SELECT COUNT()") for query in org.queries) == len(VIEWS)
    inventory, fresh = run(tmp_path, cbx1_salesforce_segment_ids_other=[CAMPAIGN], **scope)
    assert inventory["sourceAccountId"] == fresh[0][2]["sourceAccountId"] == "other"
    assert fresh[0][0] == sync.MEMBERSHIP_FULL_BATCH_STREAM


@pytest.mark.parametrize("identity", [None, "", "../different"])
def test_missing_or_invalid_org_id_stops_before_publishing(org, tmp_path, identity):
    config = tmp_path / "source-config.json"
    fields = json.loads(config.read_text())
    fields["connection_org_id"] = identity
    config.write_text(json.dumps(fields))
    with pytest.raises(ValueError, match="Salesforce"):
        run(tmp_path)
    assert org.calls == 0
    assert not (tmp_path / "output" / "data.singer").exists()


def test_scoped_request_cannot_refresh_the_same_list_in_a_relinked_org(org, tmp_path):
    config = tmp_path / "source-config.json"
    fields = json.loads(config.read_text())
    fields["connection_org_id"] = "other"
    config.write_text(json.dumps(fields))
    with pytest.raises(ValueError, match="organization"):
        run(tmp_path, [CAMPAIGN])
    assert org.calls == 0
    assert not (tmp_path / "output" / "data.singer").exists()


@pytest.mark.parametrize("full", [False, True])
def test_lead_view_removal_protects_contacts_still_represented_by_other_converted_leads(org, tmp_path, full):
    active = {"cbx1_salesforce_segment_ids_organization": ["leads"]}
    rows = [
        {"Id": "former", "ConvertedContactId": "person"},
        {"Id": "kept", "ConvertedContactId": "person"},
        {"Id": "other", "ConvertedContactId": None},
    ]
    org.lead_view = rows
    run(tmp_path, **active)
    rows.pop(0)
    _, changes = run(tmp_path, cbx1_salesforce_full_resync_list_ids_organization=["leads"] if full else [], **active)
    removal = next(data for _, _, data in changes if data.get("removedMemberIds"))
    assert removal["removedMemberIds"] == ["former"]
    assert removal["retainedMemberIds"] == ["person"]
    assert not run(tmp_path, **active)[1]


def test_scoped_import_and_full_resync_are_isolated_from_scheduled_scope(org, tmp_path):
    inventory, records = run(tmp_path, [CAMPAIGN, ACCOUNTS], cbx1_salesforce_segment_ids_organization=["accounts"])
    assert "allListIds" not in inventory
    assert {i["sourceSegmentId"] for i in inventory["lists"]} == {CAMPAIGN, ACCOUNTS}
    assert {k: set(m["memberIds"]) for _, k, m in records} == {CAMPAIGN: {"lead", "person"}, ACCOUNTS: {"company"}}
    assert all(s == sync.MEMBERSHIP_FULL_BATCH_STREAM for s, _, _ in records)
    _, again = run(tmp_path, [CAMPAIGN], cbx1_salesforce_full_resync_list_ids_organization=[CAMPAIGN])
    assert len(again) == 1 and again[0][0] == sync.MEMBERSHIP_FULL_BATCH_STREAM


def test_scheduled_membership_diff_keeps_converted_lead_when_removal_is_in_another_batch(org, tmp_path, monkeypatch):
    monkeypatch.setattr(sync, "MEMBER_BATCH_SIZE", 1)
    active = {"cbx1_salesforce_segment_ids_organization": [CAMPAIGN]}
    run(tmp_path, **active)
    org.converted = [{"Id": "lead", "ConvertedContactId": "converted"}]
    org.members = [{"ContactId": "converted"}, {"ContactId": "person"}]
    inv, changes = run(tmp_path, **active)
    assert "allListIds" in inv
    assert all(s == sync.MEMBERSHIP_CHANGES_STREAM for s, _, _ in changes)
    removed = next(m for _, _, m in changes if "lead" in m["removedMemberIds"])
    assert "converted" in removed["addedMemberIds"]
    assert changes[-1][2]["newMemberSetFingerprint"] == sync.member_set_fingerprint({"converted", "person"})
    assert not run(tmp_path, **active)[1]


def test_disabling_accounts_does_not_turn_people_into_account_members(org, tmp_path):
    org.fields.remove("AccountId")
    org.members = [{"ContactId": "person", "LeadId": "prior"}]
    inv, records = run(tmp_path, cbx1_salesforce_segment_ids_organization=[CAMPAIGN])
    assert ACCOUNTS not in inv["allListIds"]
    assert records[0][2]["memberIds"] == ["person"]
    assert not any("AccountId" in query for query in org.queries)


def test_views_fetch_only_ids_and_respect_the_limit(org, tmp_path):
    inv, records = run(tmp_path, list(VIEWS) + [CAMPAIGN], cbx1_max_members_per_list=1)
    assert {k: m["memberIds"] for _, k, m in records} == {k: [v + "1"] for k, v in VIEWS.items()}
    over = next(row for row in inv["lists"] if row["sourceSegmentId"] == CAMPAIGN)
    assert over["isOverMemberLimit"] and "snapshotMemberSetFingerprint" not in over
    assert "allListIds" not in inv


def test_unscoped_empty_inventory_sweeps_only_after_success(org, tmp_path):
    org.views.clear()
    org.campaigns.clear()
    inventory, records = run(tmp_path)
    assert inventory["allListIds"] == [] and inventory["lists"] == [] and not records


def test_partial_query_does_not_publish_a_deletion_or_snapshot(org, tmp_path):
    org.pages["query"] = {"records": [], "done": False, "totalSize": 9}
    with pytest.raises(ValueError, match="incomplete"):
        run(tmp_path)
    assert not (tmp_path / "output" / "data.singer").exists()


def test_conversion_failure_preserves_only_the_affected_snapshot_for_retry(org, tmp_path, monkeypatch):
    scope = {"cbx1_salesforce_segment_ids_organization": [CAMPAIGN, ACCOUNTS]}
    run(tmp_path, **scope)
    snapshot = Path(sync.member_snapshot_path(str(tmp_path / "snapshots"), "LKILIiNQo", "salesforce_organization_" + CAMPAIGN))
    before = snapshot.read_bytes()
    org.members = [{"ContactId": "person"}, {"AccountId": "other"}]
    original = org.get

    def unavailable(path, query):
        if query and "ConvertedContactId" in query:
            raise RuntimeError("read failed")
        return original(path, query)

    monkeypatch.setattr(org, "get", unavailable)
    inventory, rows = run(tmp_path, **scope)
    assert CAMPAIGN in inventory["allListIds"]
    assert {key: data["removedMemberIds"] for _, key, data in rows} == {ACCOUNTS: ["company"]}
    assert snapshot.read_bytes() == before
    monkeypatch.setattr(org, "get", original)
    _, rows = run(tmp_path, **scope)
    assert {key: data["removedMemberIds"] for _, key, data in rows} == {CAMPAIGN: ["lead"]}


def test_salesforce_query_follows_the_cursor_past_the_list_view_page_limit(org):
    first = [{"Id": str(i)} for i in range(2000)]
    cursor = "query/next-2000"
    org.pages["query"] = {"totalSize": 2001, "done": False, "nextRecordsUrl": sf.API + cursor, "records": first}
    org.pages[cursor] = _page([{"Id": "tail"}])
    api = sf.Salesforce({"connection_org_id": "organization", "instance_url": "https://" + HOST, "access_token": "test"})
    assert api.query("view", 2001) == (2001, [*first, {"Id": "tail"}])
    del org.pages[cursor]
    assert api.query("view", 2000) == (2001, [])


@pytest.mark.parametrize("page", [
    {"totalSize": 2, "done": True, "records": [{"Id": "first"}]},
    {"totalSize": 2, "done": False, "records": [], "nextRecordsUrl": "https://other.example/query/next"},
])
def test_incomplete_pages_never_replace_the_inventory(org, tmp_path, page):
    org.pages["query"] = page
    with pytest.raises(ValueError, match="incomplete"):
        run(tmp_path)
    assert not (tmp_path / "output" / "data.singer").exists()


def test_salesforce_rejects_untrusted_instance_and_hides_filter_values_on_auth_failure(monkeypatch):
    with pytest.raises(ValueError, match="My Domain"):
        sf.Salesforce({"connection_org_id": "organization", "instance_url": "https://tenant.my.salesforce.com.other.example", "access_token": "test"})
    session = requests.Session()

    def expired(url, **kwargs):
        assert url == "https://" + HOST + sf.API + "query"
        assert not kwargs["allow_redirects"]
        response = requests.Response()
        response.status_code = 401
        return response

    monkeypatch.setattr(requests, "Session", lambda: session)
    monkeypatch.setattr(session, "get", expired)
    api = sf.Salesforce({"connection_org_id": "organization", "instance_url": "https://" + HOST + "/", "access_token": "fresh"})
    with pytest.raises(RuntimeError, match=r"^Salesforce segment read failed \(HTTP 401\)$"):
        api.query("sensitive filter")


@pytest.mark.parametrize(("options", "member_key", "fingerprint_key"), [
    ({}, "addedMemberIds", "newMemberSetFingerprint"),
    ({"cbx1_salesforce_full_resync_list_ids_organization": [CAMPAIGN]}, "memberIds", "fullMemberSetFingerprint"),
])
def test_conversion_into_a_contact_already_in_the_campaign(org, tmp_path, options, member_key, fingerprint_key):
    run(tmp_path, [CAMPAIGN])
    org.members = [{"ContactId": "person"}]
    org.converted = [{"Id": "lead", "ConvertedContactId": "person"}]
    _, records = run(tmp_path, [CAMPAIGN], **options)
    removal = next(row for _, _, row in records if row.get("removedMemberIds"))
    assert removal[member_key] == ["person"] and removal["removedMemberIds"] == ["lead"]
    assert records[-1][2][fingerprint_key] == sync.member_set_fingerprint({"person"})


def test_empty_campaign_has_a_complete_delivery_then_sends_no_changes_after_confirmation(org, tmp_path):
    org.members = []
    tenant = {"cbx1_salesforce_segment_ids_organization": [CAMPAIGN]}
    _, rows = run(tmp_path, **tenant)
    assert len(rows) == 1 and rows[0][2]["memberIds"] == []
    tenant["cbx1_salesforce_confirmed_fingerprints_organization"] = {CAMPAIGN: sync.member_set_fingerprint(set())}
    assert run(tmp_path, **tenant)[1] == []


def test_account_rollups_bound_the_number_of_groups_in_large_salesforce_orgs(org, tmp_path):
    org.campaigns = [dict(org.campaigns[0], Id=f"campaign{i}") for i in range(201)]
    run(tmp_path)
    rollups = [q for q in org.queries if "GROUP BY" in q]
    assert len(rollups) == 2
    assert "'campaign200'" in rollups[1] and "'campaign0'" not in rollups[1]


def test_network_failure_does_not_log_salesforce_view_filters(monkeypatch):
    api = sf.Salesforce({"connection_org_id": "organization", "instance_url": "https://" + HOST, "access_token": "test"})

    def timeout(*args, **kwargs):
        raise requests.Timeout("URL with private filter values")

    monkeypatch.setattr(api.session, "get", timeout)
    with pytest.raises(RuntimeError, match="Salesforce segment read failed") as ex:
        api.query("private")
    assert "private" not in str(ex.value)
    assert "Timeout" in str(ex.value)


def test_inventory_counts_one_converted_person_and_does_not_page_unselected_views(org, tmp_path):
    org.campaigns[0].update(NumberOfLeads=None, NumberOfContacts=2)
    org.members = [{"LeadId": "past", "ContactId": "present"}, {"AccountId": "company"}]
    inv, rows = run(tmp_path, cbx1_salesforce_segment_ids_organization=["contacts"])
    counts = {item["sourceSegmentId"]: item["sourceMemberCount"] for item in inv["lists"]}
    assert counts == {CAMPAIGN: 1, ACCOUNTS: 1, "leads": 2450, "accounts": 2450, "contacts": 1}
    assert [key for _, key, _ in rows] == ["contacts"]
    assert len([q for q in org.queries if q.startswith("SELECT COUNT()")]) == 2
    assert not any(q.startswith(("SELECT Id FROM Lead ", "SELECT Id FROM Account ")) for q in org.queries)


def test_inaccessible_view_still_counts_as_present_during_deletion_checks(org, tmp_path, monkeypatch):
    get = org.get

    def unavailable(path, query):
        if "listviews/leads/" in path:
            raise RuntimeError("source unavailable")
        return get(path, query)

    monkeypatch.setattr(org, "get", unavailable)
    inventory, rows = run(tmp_path, cbx1_salesforce_segment_ids_organization=[CAMPAIGN])
    assert set(inventory["allListIds"]) == {CAMPAIGN, ACCOUNTS, *VIEWS}
    assert {r["sourceSegmentId"] for r in inventory["lists"]} == {CAMPAIGN, ACCOUNTS, "contacts", "accounts"}
    assert [k for _, k, _ in rows] == [CAMPAIGN]
    with pytest.raises(RuntimeError, match="source unavailable"):
        run(tmp_path, ["leads"])
    assert not (tmp_path / "output" / "data.singer").exists()


def test_local_inventory_uses_the_working_directory_without_job_environment(org, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("ROOT_DIR")
    monkeypatch.delenv("JOB_ID")
    inventory, _ = run(tmp_path)
    assert set(inventory["allListIds"]) == {CAMPAIGN, ACCOUNTS, *VIEWS}

def test_shared_flow_keeps_snapshots_separate_even_when_both_crms_supply_the_same_id(org, tmp_path):
    snapshots = str(tmp_path / "snapshots")
    sync.write_list_snapshot(snapshots, "LKILIiNQo", CAMPAIGN, ["hubspotMember"])
    _, records = run(tmp_path, [CAMPAIGN])
    assert [stream for stream, _, _ in records] == [sync.MEMBERSHIP_FULL_BATCH_STREAM]
    assert not run(tmp_path, [CAMPAIGN])[1]
    assert sync.read_list_snapshot(snapshots, "LKILIiNQo", CAMPAIGN)["members"] == {"hubspotMember"}


def test_count_query_preserves_order_by_inside_a_filter_literal(org, tmp_path, monkeypatch):
    get = org.get

    def quoted(path, query):
        if "listviews/leads/" in path:
            return {"query": "SELECT Name FROM Lead WHERE Name = 'new ORDER BY team' ORDER BY Name, Id"}
        if query and query.startswith("SELECT COUNT() FROM Lead"):
            assert query == "SELECT COUNT() FROM Lead WHERE Name = 'new ORDER BY team'"
            return {"totalSize": 0, "records": [], "done": True}
        return get(path, query)

    monkeypatch.setattr(org, "get", quoted)
    inventory, _ = run(tmp_path)
    assert "leads" in inventory["allListIds"]


@pytest.mark.parametrize("broken", ["leads", CAMPAIGN, ACCOUNTS])
def test_scheduled_read_skips_only_unreadable_membership_and_retains_inventory_id(
    org, tmp_path, monkeypatch, caplog, broken
):
    scope = {CAMPAIGN, ACCOUNTS, "leads", "contacts"}
    get = org.get

    def unavailable(path, query):
        if query and ((broken == "leads" and "Id FROM Lead WHERE" in query)
                      or (broken == CAMPAIGN and query.startswith("SELECT ContactId, LeadId"))
                      or (broken == ACCOUNTS and query.startswith("SELECT AccountId"))):
            raise RuntimeError("sensitive filter")
        return get(path, query)

    monkeypatch.setattr(org, "get", unavailable)
    inventory, rows = run(tmp_path, cbx1_salesforce_segment_ids_organization=sorted(scope))
    assert {key for _, key, _ in rows} == scope - {broken}
    assert set(inventory["allListIds"]) == {CAMPAIGN, ACCOUNTS, *VIEWS}
    assert broken not in {r["sourceSegmentId"] for r in inventory["lists"]}
    assert sync.read_list_snapshot(str(tmp_path / "snapshots"), "LKILIiNQo", "salesforce_organization_" + broken) is None
    assert broken in caplog.text and "sensitive filter" not in caplog.text
    with pytest.raises(RuntimeError):
        run(tmp_path, [broken])


def test_campaign_access_is_optional_for_views_but_missing_inventory_never_sweeps(org, tmp_path, monkeypatch):
    get = org.get

    def unavailable(path, query):
        if query and " FROM Campaign" in query:
            raise RuntimeError("denied")
        return get(path, query)

    monkeypatch.setattr(org, "get", unavailable)
    inventory, rows = run(tmp_path, cbx1_salesforce_segment_ids_organization=["contacts", CAMPAIGN])
    assert {row["sourceSegmentId"] for row in inventory["lists"]} == set(VIEWS)
    assert "allListIds" not in inventory
    assert [key for _, key, _ in rows] == ["contacts"]
    _, scoped = run(tmp_path, ["leads"])
    assert [key for _, key, _ in scoped] == ["leads"]
    with pytest.raises(RuntimeError):
        run(tmp_path, [CAMPAIGN])


def test_unselected_view_counts_refresh_daily_but_members_and_new_views_are_always_fresh(org, tmp_path, monkeypatch):
    import time

    monkeypatch.setattr(time, "time", lambda: 1700000000)
    get = org.get
    describes = []

    def count_calls(path, query):
        if "listviews/" in path:
            describes.append(path.split("/")[3])
        return get(path, query)

    monkeypatch.setattr(org, "get", count_calls)
    scope = {"cbx1_salesforce_segment_ids_organization": ["contacts"]}
    first, _ = run(tmp_path, **scope)
    assert len(describes) == 3
    describes.clear()
    org.queries.clear()
    org.views["new"] = "Lead"
    second, _ = run(tmp_path, **scope)
    assert sorted(describes) == ["contacts", "new"]
    assert sum(q.startswith("SELECT COUNT()") for q in org.queries) == 1
    assert "SELECT Id FROM Contact WHERE Name != null ORDER BY Name" in org.queries
    for inv in (first, second):
        assert next(v["sourceMemberCount"] for v in inv["lists"] if v["sourceSegmentId"] == "leads") == 2450
    describes.clear()
    monkeypatch.setattr(time, "time", lambda: 1700086401)
    run(tmp_path, **scope)
    assert set(describes) == set(org.views)
    describes.clear()
    _, rows = run(tmp_path, ["leads"])
    assert describes == ["leads"] and rows[0][1] == "leads"


def test_log_only_includes_salesforce_error_code_and_id(org, tmp_path, monkeypatch, caplog):
    response = requests.Response()
    response.status_code = 400
    response._content = b'[{"errorCode":"INVALID_FIELD","message":"private customer data"}]'
    get = org.get

    def unavailable(path, query):
        if "listviews/leads/" in path:
            return response
        return get(path, query)

    monkeypatch.setattr(org, "get", unavailable)
    run(tmp_path, cbx1_salesforce_segment_ids_organization=["leads"])
    assert "leads" in caplog.text and "INVALID_FIELD" in caplog.text
    assert "private customer data" not in caplog.text


def test_one_imported_view_among_a_thousand_uses_only_six_calls_on_repeat(org, tmp_path):
    org.views = {f"view{i}": "Lead" for i in range(1000)}
    for expected in (2004, 6):
        org.calls = 0
        _, records = run(tmp_path, cbx1_salesforce_segment_ids_organization=["view999"])
        assert org.calls == expected
        final = next(data for _, _, data in records if "allListIds" in data)
        assert set(final["allListIds"]) == {CAMPAIGN, ACCOUNTS, *org.views}


def test_unreadable_or_unwritable_count_cache_does_not_block_sync(org, tmp_path):
    cache = tmp_path / "snapshots" / "salesforce_view_counts_organization_LKILIiNQo.json"
    cache.parent.mkdir()
    cache.write_text(json.dumps({"day": int(sf.time.time() // 86400), "counts": {"leads": "invalid"}}))
    inventory, _ = run(tmp_path)
    assert next(v for v in inventory["lists"] if v["sourceSegmentId"] == "leads")["sourceMemberCount"] == 2450
    cache.unlink()
    cache.mkdir()
    _, records = run(tmp_path, cbx1_salesforce_segment_ids_organization=[CAMPAIGN])
    assert [key for _, key, _ in records] == [CAMPAIGN]


@pytest.mark.parametrize(("full", "field"), [(True, "memberIds"), (False, "addedMemberIds")])
def test_invisible_lead_cannot_remove_a_contact_in_another_batch(org, tmp_path, full, field):
    scope = {"cbx1_salesforce_segment_ids_organization": [CAMPAIGN]}
    org.members.append({"ContactId": "departed"})
    run(tmp_path, **scope)
    org.members = [{"ContactId": "person"}]
    org.converted = []
    _, records = run(tmp_path, cbx1_salesforce_full_resync_list_ids_organization=[CAMPAIGN] if full else [], **scope)
    removed = next(row for _, _, row in records if row.get("removedMemberIds"))
    assert set(removed["removedMemberIds"]) == {"lead", "departed"}
    assert removed[field] == ["person"]


@pytest.mark.parametrize("full", [True, False])
@pytest.mark.parametrize("count", [sync.MEMBER_BATCH_SIZE, sync.MEMBER_BATCH_SIZE + 1])
def test_purged_lead_does_not_block_a_large_campaign_or_repeat_member_writes(org, tmp_path, full, count):
    scope = {"cbx1_salesforce_segment_ids_organization": [CAMPAIGN]}
    run(tmp_path, **scope)
    contacts = [f"person{i}" for i in range(count)]
    org.members = [{"ContactId": c} for c in contacts]
    _, records = run(tmp_path, cbx1_salesforce_full_resync_list_ids_organization=[CAMPAIGN] if full else [], **scope)
    removal = next(row for _, _, row in records if "lead" in row.get("removedMemberIds", []))
    assert set(removal["retainedMemberIds"]) == set(contacts)
    writes = [i for _, _, row in records for i in row.get("memberIds", row.get("addedMemberIds", []))]
    assert sorted(writes) == sorted(contacts)
    for _, _, row in records:
        added = row.get("memberIds", row.get("addedMemberIds", []))
        assert len(added) + len(row.get("removedMemberIds", [])) <= sync.MEMBER_BATCH_SIZE
    assert not run(tmp_path, **scope)[1]
    org.members.append({"ContactId": "later"})
    _, update = run(tmp_path, **scope)
    assert update[0][2]["addedMemberIds"] == ["later"]


def test_campaign_member_pair_needs_no_lookup_of_the_converted_lead(org, tmp_path):
    run(tmp_path, [CAMPAIGN])
    org.members = [{"LeadId": "lead", "ContactId": "person"}]
    _, records = run(tmp_path, [CAMPAIGN])
    assert records[0][2]["addedMemberIds"] == ["person"]
    assert records[0][2]["removedMemberIds"] == ["lead"]
    assert not any("ConvertedContactId" in query for query in org.queries)


def test_contact_removal_needs_no_lead_lookup(org, tmp_path):
    org.members = [{"ContactId": "person"}, {"ContactId": "departed"}]
    run(tmp_path, [CAMPAIGN])
    org.members.pop()
    _, rows = run(tmp_path, [CAMPAIGN])
    assert rows[0][2]["removedMemberIds"] == ["departed"]
    assert not any("ConvertedContactId" in query for query in org.queries)


def test_an_unconverted_lead_can_leave_without_repeating_unrelated_contacts(org, tmp_path):
    run(tmp_path, [CAMPAIGN])
    org.members = [{"ContactId": "person"}]
    org.converted = [{"Id": "lead", "ConvertedContactId": None}]
    _, rows = run(tmp_path, [CAMPAIGN])
    assert rows[0][2]["removedMemberIds"] == ["lead"] and rows[0][2]["addedMemberIds"] == []
