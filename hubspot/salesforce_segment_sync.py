"""Salesforce Campaigns and SOQL-compatible List Views, mirrored as read-only segments."""

import json
import logging
import os
import re
import time
from pathlib import Path
from urllib.parse import urlsplit

import requests

from hubspot_list_sync_handler import (
    MEMBER_BATCH_SIZE,
    MEMBERSHIP_FULL_BATCH_STREAM,
    SEGMENTS_STREAM,
    SegmentSyncHandler,
    apply_confirmation,
    build_membership_records,
    inventory_batches,
    member_set_fingerprint,
    members_possibly_held,
    read_list_snapshot,
    read_max_members_per_list,
    read_source_config,
    read_tenant_config_key,
)

logger = logging.getLogger(__name__)

API = "/services/data/v61.0/"
OBJECTS = ("Lead", "Contact", "Account")
REQUESTED = "cbx1_requested_segment_ids"
CAMPAIGN_COUNT_BATCH_SIZE = 200
CAMPAIGN_ACCOUNT_SUFFIX = ":Account"


def _id(value):
    if not isinstance(value, str) or not value.isascii() or not value.isalnum():
        raise ValueError("Invalid Salesforce record ID")
    return value


class SalesforceReadError(RuntimeError):
    def __init__(self, response):
        # Never include the URL, filter values, or Salesforce's free-text messages in job logs.
        if isinstance(response, requests.RequestException):
            super().__init__(f"Salesforce segment read failed ({type(response).__name__})")
            return
        try:
            data = response.json()
        except ValueError:
            data = None
        error = data[0] if isinstance(data, list) and data else data
        code = error.get("errorCode") if isinstance(error, dict) else None
        suffix = f" {code}" if isinstance(code, str) and re.fullmatch(r"[A-Z][A-Z0-9_]{0,79}", code) else ""
        super().__init__(f"Salesforce segment read failed (HTTP {response.status_code}){suffix}")


def _reason(error):
    return str(error) if isinstance(error, SalesforceReadError) else type(error).__name__


class Salesforce:
    def __init__(self, config):
        self.origin = config["instance_url"].rstrip("/")
        if not re.fullmatch(r"https://(?:[a-zA-Z0-9-]+\.)+my\.salesforce\.com", self.origin):
            raise ValueError("Expected a Salesforce My Domain instance")
        self.organization_id = _id(config.get("connection_org_id"))
        self.session = requests.Session()
        self.session.headers.update({"Authorization": "Bearer " + config["access_token"]})

    def get(self, path, query=None):
        try:
            response = self.session.get(
                self.origin + API + path, params={"q": query} if query else None, timeout=45, allow_redirects=False
            )
        except requests.RequestException as error:
            raise SalesforceReadError(error) from None
        if response.status_code != 200:
            raise SalesforceReadError(response)
        return response.json()

    def query(self, statement, limit=None, *, include_deleted=False):
        page = self.get("queryAll" if include_deleted else "query", statement)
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

    def view_members(self, obj, view_id, selected, limit):
        # The List View results resource caps the page. Use the view's own filters and sharing scope
        # with a SOQL cursor for selected views, and only a count for the rest.
        query = self.get(f"sobjects/{obj}/listviews/{view_id}/describe")["query"]
        match = re.match(rf"SELECT\s+.+?\s+FROM\s+{obj}\b", query, re.IGNORECASE | re.DOTALL)
        if not match:
            raise ValueError("List View query does not match the Salesforce object")
        filters = query[match.end():]
        if not selected:
            before, order, sort = filters.rpartition(" ORDER BY ")
            if order and "'" not in sort:
                filters = before
            count = self.get("query", f"SELECT COUNT() FROM {obj}" + filters)
            return count["totalSize"], set(), None
        fields = "Id, ConvertedContactId" if obj == "Lead" else "Id"
        size, rows = self.query(f"SELECT {fields} FROM {obj}" + filters, limit)
        members = {_id(row["Id"]) for row in rows}
        if obj != "Lead":
            return size, members, None
        converted = {_id(row["Id"]): _id(row["ConvertedContactId"]) for row in rows if row.get("ConvertedContactId")}
        return size, members, (members, converted)

    def list_views(self, requested):
        _, views = self.query(
            "SELECT Id, Name, SobjectType FROM ListView "
            "WHERE IsSoqlCompatible = true AND SobjectType IN ('Lead', 'Contact', 'Account')"
        )
        return [
            _entry(_id(view["Id"]), view["Name"], view["SobjectType"], "ListView", None)
            for view in views if view["SobjectType"] in OBJECTS and (requested is None or view["Id"] in requested)
        ]

    def campaign_counts(self, campaigns, accounts_enabled):
        # Count CampaignMember rows once even if the Lead was converted. Aggregate queries cannot
        # use queryMore, so bound both the number of groups and the URL length.
        counts = {}
        account_count = ", COUNT(AccountId) accounts" if accounts_enabled else ""
        for start in range(0, len(campaigns), CAMPAIGN_COUNT_BATCH_SIZE):
            batch = campaigns[start:start + CAMPAIGN_COUNT_BATCH_SIZE]
            ids = ", ".join(f"'{_id(c['Id'])}'" for c in batch)
            _, groups = self.query(
                f"SELECT CampaignId, COUNT(Id) size{account_count} FROM CampaignMember "
                f"WHERE CampaignId IN ({ids}) GROUP BY CampaignId"
            )
            for row in groups:
                accounts = row.get("accounts", 0)
                counts[row["CampaignId"]] = row["size"] - accounts
                counts[row["CampaignId"] + CAMPAIGN_ACCOUNT_SUFFIX] = accounts
        return counts

    def campaign_members(self, campaign_id, obj, limit):
        if obj == "Account":
            count, rows = self.query(
                f"SELECT AccountId FROM CampaignMember WHERE CampaignId = '{campaign_id}' AND AccountId != null",
                limit,
            )
            return count, {_id(row["AccountId"]) for row in rows}, None
        count, rows = self.query(
            "SELECT ContactId, LeadId FROM CampaignMember "
            f"WHERE CampaignId = '{campaign_id}' AND (LeadId != null OR ContactId != null)", limit
        )
        contacts = {_id(row["ContactId"]) for row in rows if row.get("ContactId")}
        leads = {_id(row["LeadId"]) for row in rows if not row.get("ContactId")}
        converted = {_id(row["LeadId"]): _id(row["ContactId"]) for row in rows
                     if row.get("LeadId") and row.get("ContactId")}
        return count, contacts | leads, (leads, converted)

    def campaigns(self, requested):
        _, campaigns = self.query("SELECT Id, Name FROM Campaign")
        if not campaigns:
            return
        fields = {field["name"] for field in self.get("sobjects/CampaignMember/describe")["fields"]}
        accounts_enabled = "AccountId" in fields
        counts = self.campaign_counts(campaigns, accounts_enabled) if requested is None else {}
        for row in campaigns:
            campaign_id = _id(row["Id"])
            audiences = [(campaign_id, row["Name"], "Contact")]
            if accounts_enabled:
                audiences.append((campaign_id + CAMPAIGN_ACCOUNT_SUFFIX, row["Name"] + " (Accounts)", "Account"))
            for source_id, name, obj in audiences:
                if requested is not None and source_id not in requested:
                    continue
                yield _entry(source_id, name, obj, "Campaign", counts.get(source_id, 0))

    def inventory(self, requested):
        views = self.list_views(requested)
        if requested is not None and set(requested).issubset(v["sourceSegmentId"] for v in views):
            return views, False
        try:
            return list(self.campaigns(requested)) + views, requested is None
        except (RuntimeError, ValueError, KeyError) as error:
            if requested is not None:
                raise
            logger.warning("Could not read Campaign inventory (%s). Skipping deletion checks.", _reason(error))
            return views, False

    def members(self, entry, selected, limit, counts):
        segment_id = entry["sourceSegmentId"]
        obj = entry["objectTypeId"]
        if entry["sourceListType"] == "Campaign":
            if selected:
                return self.campaign_members(segment_id.removesuffix(CAMPAIGN_ACCOUNT_SUFFIX), obj, limit)
            return entry["sourceMemberCount"], set(), None
        if not selected and segment_id in counts:
            return counts[segment_id], set(), None
        return self.view_members(obj, segment_id, selected, limit)

    def _retained_contacts(self, removed, contacts, converted):
        # CampaignMember can still carry both IDs. Query only former Leads without that direct link.
        missing = removed.difference(converted)
        retained = {converted[key] for key in removed if key in converted}
        if missing:
            ids = ", ".join(f"'{_id(value)}'" for value in sorted(missing))
            _, leads = self.query(
                f"SELECT Id, ConvertedContactId FROM Lead WHERE Id IN ({ids})", include_deleted=True
            )
            if missing.difference(row["Id"] for row in leads):
                return contacts
            retained.update(row["ConvertedContactId"] for row in leads)
        return retained & contacts

    def keep_converted_contacts(self, records, stream, contacts, previous_leads, converted):
        # Reassert a converted Contact with its Lead removal even when it arrived in an earlier batch.
        field = "memberIds" if stream == MEMBERSHIP_FULL_BATCH_STREAM else "addedMemberIds"
        for record in records:
            data = record["data"]
            removed = previous_leads.intersection(data.get("removedMemberIds", []))
            if not removed or not contacts:
                continue
            retained = self._retained_contacts(removed, contacts, converted)
            if not retained:
                continue
            present = retained.union(data.get(field, []))
            if len(present) + len(data["removedMemberIds"]) <= MEMBER_BATCH_SIZE:
                data[field] = sorted(present)
            else:
                # A purged Lead has no conversion link. The importer can check its saved Contact ID
                # against the current members without writing the entire Campaign a second time.
                data["retainedMemberIds"] = sorted(retained)


def _entry(source_id, name, obj, kind, count):
    return {"sourceSegmentId": source_id, "name": name, "objectTypeId": obj,
            "sourceListType": kind, "sourceMemberCount": count}


def _read_view_counts(path, day):
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    if isinstance(data, dict) and data.get("day") == day and isinstance(data.get("counts"), dict):
        return {k: v for k, v in data["counts"].items() if type(v) is int and v >= 0}
    return {}


def _save_view_counts(path, day, previous, entries):
    counts = {row["sourceSegmentId"]: row["sourceMemberCount"] for row in entries if row["sourceListType"] == "ListView"}
    if counts == previous:
        return
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({"day": day, "counts": counts}), encoding="utf-8")
    except OSError:
        logger.warning("Could not save Salesforce List View counts. Next run will refresh them.")


class SalesforceSegmentSyncHandler(SegmentSyncHandler):
    def handle_read(self):
        root = os.environ.get("ROOT_DIR", ".")
        job_id = os.environ.get("JOB_ID")
        # The per-run tap config contains the job override. HotGlue refreshes the Salesforce token
        # in source-config.json, and the earlier tap token can already be invalid by the ETL stage.
        config = json.loads((Path(root) / "source-config.json").read_text(encoding="utf-8"))
        api = Salesforce(config)
        run = read_source_config(root)
        requested = run.get(REQUESTED)
        if requested is not None and run.get("cbx1_requested_source_account_id") != api.organization_id:
            raise ValueError("The selected segments belong to a different Salesforce organization")

        def tenant(key, default):
            name = f"cbx1_salesforce_{key}_{api.organization_id}"
            return read_tenant_config_key(root, self.snapshot_dir, name) or default

        scope = set(requested if requested is not None else tenant("segment_ids", []))
        full = set(tenant("full_resync_list_ids", []))
        confirmed = tenant("confirmed_fingerprints", {})
        limit = read_max_members_per_list(root, self.snapshot_dir)
        inventory, complete = api.inventory(requested)

        # Unselected views cost two API calls each. Their counts can wait until tomorrow, but an import
        # must always use fresh membership, including for the over-limit check.
        cache_path = Path(self.snapshot_dir) / f"salesforce_view_counts_{api.organization_id}_{self.flow_id}.json"
        day = int(time.time() // 86400)
        counts = _read_view_counts(cache_path, day) if requested is None else {}
        entries, skipped, deliveries = [], [], []
        for entry in inventory:
            segment_id = entry["sourceSegmentId"]
            try:
                count, members, lead_info = api.members(entry, segment_id in scope, limit, counts)
                entry["sourceMemberCount"] = count
                if count > limit:
                    entry["isOverMemberLimit"] = True
                elif segment_id in scope:
                    deliveries.append(self._membership(
                        api, entry, members, lead_info, segment_id in full, confirmed.get(segment_id), job_id
                    ))
                entries.append(entry)
            except (RuntimeError, ValueError, KeyError) as error:
                logger.warning("Could not read Salesforce segment %s (%s)", segment_id, _reason(error))
                if requested is not None:
                    raise
                skipped.append(segment_id)

        batches = inventory_batches(
            entries, api.organization_id, complete, job_id, source="SALESFORCE",
            skipped_ids=skipped, source_host=urlsplit(api.origin).hostname,
        )
        self._write_delivery(batches, deliveries)
        if requested is None:
            _save_view_counts(cache_path, day, counts, entries)

    def _membership(self, api, entry, members, lead_info, full, confirmed, job_id):
        segment_id = entry["sourceSegmentId"]
        # A renamed org keeps its history. A different org linked to this flow starts fresh.
        snapshot_id = f"salesforce_{api.organization_id}_{segment_id}"
        snapshot = read_list_snapshot(self.snapshot_dir, self.flow_id, snapshot_id)
        if snapshot:
            apply_confirmation(snapshot, confirmed)
        records, stream, sent = build_membership_records(
            segment_id, members, snapshot, full, job_id, source="SALESFORCE"
        )
        signals = None
        retained = []
        if lead_info is not None:
            leads, converted = lead_info
            if entry["sourceListType"] == "ListView":
                # Several converted Leads can represent one person. Only the surviving conversions need checking.
                retained = sorted(set(converted.values()))
            else:
                # Keep Lead provenance until the backend confirms removals, including across full retries.
                held = members_possibly_held(snapshot)
                prior = (snapshot or {}).get("change_signals") or {}
                previous_leads = held.intersection(prior.get("leadIds", held))
                api.keep_converted_contacts(records, stream, members - leads, previous_leads, converted)
                signals = {"leadIds": sorted(leads | previous_leads)}
        for record in records:
            data = record["data"]
            data["sourceAccountId"] = api.organization_id
            if retained and data.get("removedMemberIds"):
                data["retainedMemberIds"] = retained
        entry["snapshotMemberSetFingerprint"] = member_set_fingerprint(members)
        return (records, stream), (snapshot_id, members, snapshot, sent, signals)

    def _write_delivery(self, inventory, deliveries):
        self._write_segment_records(inventory, SEGMENTS_STREAM)
        for (records, stream), _ in deliveries:
            self._write_segment_records(records, stream)
        # Only advance snapshots after all streams are on disk.
        for _, snapshot in deliveries:
            self._save_membership_snapshot(*snapshot)
