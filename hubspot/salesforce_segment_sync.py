"""Salesforce Campaigns and SOQL-compatible List Views, mirrored as read-only segments."""

import json
import os
import re
from pathlib import Path
from urllib.parse import urlsplit

import requests

from hubspot_list_sync_handler import (
    MEMBERSHIP_FULL_BATCH_STREAM,
    SEGMENTS_STREAM,
    SegmentSyncHandler,
    apply_confirmation,
    build_membership_records,
    inventory_batches,
    member_set_fingerprint,
    read_list_snapshot,
    read_max_members_per_list,
    read_source_config,
    read_tenant_config_key,
)

API = "/services/data/v61.0/"
OBJECTS = ("Lead", "Contact", "Account")
REQUESTED = "cbx1_requested_segment_ids"
CAMPAIGN_COUNT_BATCH_SIZE = 200


def _id(value):
    if not isinstance(value, str) or not value.isascii() or not value.isalnum():
        raise ValueError("Invalid Salesforce record ID")
    return value


class Salesforce:
    def __init__(self, config):
        self.origin = config["instance_url"].rstrip("/")
        if not re.fullmatch(r"https://(?:[a-zA-Z0-9-]+\.)+my\.salesforce\.com", self.origin):
            raise ValueError("Expected a Salesforce My Domain instance")
        self.session = requests.Session()
        self.session.headers.update({"Authorization": "Bearer " + config["access_token"]})

    def get(self, path, query=None):
        try:
            response = self.session.get(
                self.origin + API + path, params={"q": query} if query else None, timeout=45, allow_redirects=False
            )
        except requests.RequestException:
            raise RuntimeError("Salesforce segment read failed") from None
        if response.status_code != 200:
            # Neither the URL (view filters) nor the response (customer data) belongs in job logs.
            raise RuntimeError(f"Salesforce segment read failed (HTTP {response.status_code})")
        return response.json()

    def query(self, statement, limit=None):
        page = self.get("query", statement)
        size = page["totalSize"]
        if limit is not None and size > limit:
            return size, []
        records = list(page["records"])
        while not page.get("done"):
            cursor = page.get("nextRecordsUrl", "")
            if not re.fullmatch(re.escape(API) + r"query/[\w-]+", cursor):
                raise ValueError("Salesforce returned an incomplete query")
            page = self.get(cursor[len(API):])
            records.extend(page["records"])
        if len(records) != size:
            raise ValueError("Salesforce returned an incomplete query")
        return size, records

    def list_views(self, requested, scope, limit):
        _, views = self.query(
            "SELECT Id, Name, SobjectType FROM ListView "
            "WHERE IsSoqlCompatible = true AND SobjectType IN ('Lead', 'Contact', 'Account')"
        )
        for view in views:
            view_id = _id(view["Id"])
            obj = view["SobjectType"]
            if obj not in OBJECTS or (requested is not None and view_id not in requested):
                continue
            # The List View results resource caps the page. Salesforce's own SOQL keeps the view's
            # filters and sharing scope and lets us follow a query cursor past 2,000 members.
            query = self.get(f"sobjects/{obj}/listviews/{view_id}/describe")["query"]
            match = re.match(rf"SELECT\s+.+?\s+FROM\s+{obj}\b", query, re.IGNORECASE | re.DOTALL)
            if not match:
                raise ValueError("List View query does not match the Salesforce object")
            size, rows = self.query(f"SELECT Id FROM {obj}" + query[match.end():], limit if view_id in scope else 0)
            yield _entry(view_id, view["Name"], obj, "ListView", size), {_id(row["Id"]) for row in rows}

    def account_counts(self, campaigns):
        # Aggregate queries do not support queryMore. Bound both the number of groups and the URL length.
        counts = {}
        for start in range(0, len(campaigns), CAMPAIGN_COUNT_BATCH_SIZE):
            batch = campaigns[start:start + CAMPAIGN_COUNT_BATCH_SIZE]
            ids = ", ".join(f"'{_id(c['Id'])}'" for c in batch)
            _, groups = self.query(
                "SELECT CampaignId, COUNT(Id) size FROM CampaignMember "
                f"WHERE AccountId != null AND CampaignId IN ({ids}) GROUP BY CampaignId"
            )
            counts.update({row["CampaignId"]: row["size"] for row in groups})
        return counts

    def campaign_people(self, campaign_id, limit):
        count, rows = self.query(
            "SELECT ContactId, LeadId FROM CampaignMember "
            f"WHERE CampaignId = '{campaign_id}' AND (LeadId != null OR ContactId != null)", limit
        )
        return count, {_id(row.get("ContactId") or row["LeadId"]) for row in rows}

    def campaigns(self, requested, scope, limit):
        _, campaigns = self.query("SELECT Id, Name, NumberOfLeads, NumberOfContacts FROM Campaign")
        if not campaigns:
            return
        fields = {field["name"] for field in self.get("sobjects/CampaignMember/describe")["fields"]}
        accounts_enabled = "AccountId" in fields
        counts = self.account_counts(campaigns) if accounts_enabled and requested is None else {}
        for row in campaigns:
            campaign_id = _id(row["Id"])
            if requested is None or campaign_id in requested:
                count = row["NumberOfLeads"] + row["NumberOfContacts"]
                members = set()
                if campaign_id in scope:
                    count, members = self.campaign_people(campaign_id, limit)
                yield _entry(campaign_id, row["Name"], "Contact", "Campaign", count), members

            account_id = campaign_id + ":Account"
            if not accounts_enabled or (requested is not None and account_id not in requested):
                continue
            count = counts.get(campaign_id, 0)
            members = set()
            if account_id in scope:
                count, rows = self.query(
                    f"SELECT AccountId FROM CampaignMember WHERE CampaignId = '{campaign_id}' AND AccountId != null",
                    limit,
                )
                members = {_id(r["AccountId"]) for r in rows}
            yield _entry(account_id, row["Name"] + " (Accounts)", "Account", "Campaign", count), members

    def keep_converted_contacts(self, records, stream, members):
        # A conversion can span batches, or the Contact can already belong to this Campaign. Reassert
        # it with the Lead removal so the backend can drop a pending Lead without removing their person.
        field = "memberIds" if stream == MEMBERSHIP_FULL_BATCH_STREAM else "addedMemberIds"
        for record in records:
            data = record["data"]
            removed = data.get("removedMemberIds")
            if not removed or not members:
                continue
            ids = ", ".join(f"'{_id(value)}'" for value in removed)
            _, leads = self.query(
                f"SELECT ConvertedContactId FROM Lead WHERE IsConverted = true AND Id IN ({ids})"
            )
            retained = {row["ConvertedContactId"] for row in leads} & members
            if retained:
                data[field] = sorted(set(data.get(field, [])) | retained)


def _entry(source_id, name, obj, kind, count):
    return {"sourceSegmentId": source_id, "name": name, "objectTypeId": obj,
            "sourceListType": kind, "sourceMemberCount": count}


class SalesforceSegmentSyncHandler(SegmentSyncHandler):
    def handle_read(self):
        root = os.environ["ROOT_DIR"]
        job_id = os.environ["JOB_ID"]
        # The per-run tap config contains the job override. HotGlue refreshes the Salesforce token
        # in source-config.json, and the earlier tap token can already be invalid by the ETL stage.
        config = json.loads((Path(root) / "source-config.json").read_text(encoding="utf-8"))
        api = Salesforce(config)
        requested = read_source_config(root).get(REQUESTED)

        def tenant(key):
            return read_tenant_config_key(root, self.snapshot_dir, "cbx1_salesforce_" + key)

        scope = set(requested if requested is not None else tenant("segment_ids") or [])
        full = set(tenant("full_resync_list_ids") or [])
        confirmed = tenant("confirmed_fingerprints") or {}
        limit = read_max_members_per_list(root, self.snapshot_dir)
        sources = [*api.campaigns(requested, scope, limit), *api.list_views(requested, scope, limit)]
        writes = []
        snapshots = []
        for entry, members in sources:
            segment_id = entry["sourceSegmentId"]
            if entry["sourceMemberCount"] > limit:
                entry["isOverMemberLimit"] = True
                continue
            if segment_id not in scope:
                continue
            snapshot = read_list_snapshot(self.snapshot_dir, self.flow_id, segment_id)
            if snapshot:
                apply_confirmation(snapshot, confirmed.get(segment_id))
            records, stream, sent = build_membership_records(
                segment_id, members, snapshot, segment_id in full, job_id, source="SALESFORCE"
            )
            if entry["sourceListType"] == "Campaign" and entry["objectTypeId"] == "Contact":
                api.keep_converted_contacts(records, stream, members)
            entry["snapshotMemberSetFingerprint"] = member_set_fingerprint(members)
            writes.append((records, stream))
            snapshots.append((segment_id, members, snapshot, sent))

        inventory = inventory_batches(
            [entry for entry, _ in sources], urlsplit(api.origin).hostname, requested is None, job_id, source="SALESFORCE"
        )
        self._write_delivery(inventory, writes, snapshots)

    def _write_delivery(self, inventory, writes, snapshots):
        self._write_segment_records(inventory, SEGMENTS_STREAM)
        for records, stream in writes:
            self._write_segment_records(records, stream)
        # A failed conversion lookup or output write must not advance any list's baseline before a retry.
        for segment_id, members, snapshot, sent in snapshots:
            self._save_membership_snapshot(segment_id, members, snapshot, sent)
