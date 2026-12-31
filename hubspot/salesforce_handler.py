#!/usr/bin/env python
# coding: utf-8

"""
Salesforce-specific ETL handler.

This module implements the Salesforce-specific logic for both read and write operations,
including the Contact/Lead split functionality and field mapping transformations.
"""

import json
import logging
import os
import re
from datetime import date
from decimal import Decimal
from typing import Dict, Optional

import gluestick as gs
import pandas as pd

from base_handler import BaseETLHandler
from utils import (
    map_stream_data,
    drop_sent_records,
    split_contacts_by_account,
    get_contact_data,
    transform_dot_notation_to_nested,
)

logger = logging.getLogger(__name__)


class SalesforceHandler(BaseETLHandler):
    """
    Handler for Salesforce ETL operations.
    
    This handler manages the specific requirements for Salesforce data transformations,
    including:
    - Dynamic contact mapping (splitting contacts into Contacts and Leads)
    - Account association management
    - Salesforce-specific field transformations
    """
    
    def __init__(self, *args, target_config: Optional[Dict] = None, **kwargs):
        """
        Initialize the Salesforce handler.
        
        Args:
            *args: Arguments passed to parent class
            target_config: Target configuration containing Salesforce-specific settings
            **kwargs: Additional keyword arguments passed to parent class
        """
        super().__init__(*args, **kwargs)
        self.target_config = target_config or {}
        self.connector_id = "salesforce"
    
    def handle_write(self) -> None:
        """
        Handle the write operation for Salesforce.

        Processes the source streams CBX1 hands the write job:
        - ``contacts`` -> split into Salesforce Contacts (account-linked) and Leads
          (accountless), with field mapping and the Contact/Lead transformations.
        - ``accounts`` -> Salesforce Accounts, when the flow has an ``accounts/Account`` mapping.

        Accounts are written so the target connector can record the
        ``CBX1-account-id -> SF-Account-Id`` snapshot that the contact split relies on to
        attach Contacts to their Account (the snapshot is empty until accounts sync).
        """
        if not self.mapping_for_flow:
            self._write_linked_records()
            return

        streams = self.list_available_streams()
        logger.info(f"Salesforce write: evaluating {len(streams)} streams")

        for stream in streams:
            if stream == "contacts":
                # Special handling for contacts (split into Contacts/Leads)
                self._handle_contacts_write()
            elif stream == "accounts":
                self._handle_accounts_write()
            else:
                logger.info(f"Salesforce write: skipping unsupported stream '{stream}' by policy")

    def _write_linked_records(self) -> None:
        # The backend defaults already use Salesforce field names. A Contact without
        # an Account is still a Contact, and a linked Lead stays a Lead until conversion.
        person = ["FirstName", "LastName", "Email", "Phone", "MobilePhone", "Title", "Salutation"]
        address = ["Street", "City", "State", "PostalCode", "Country"]
        streams = set(self.list_available_streams())
        for stream, kinds in (
            ("accounts", [("Account", ["Name", "Description", "Industry", "NumberOfEmployees"])]),
            ("contacts", [("Contact", person + address + ["Department"]),
                          ("Lead", person + address + ["Company", "Website", "Status"])]),
        ):
            if stream not in streams:
                continue
            rows = self.get_stream_data(stream)
            required = {"crmSystem", "crmAssociationId", "id"}
            if stream == "contacts":
                required.add("crmAssociationType")
            if rows is None or rows.empty or not required.issubset(rows.columns):
                logger.info("Skipping %s: no rows with Salesforce identity columns", stream)
                continue
            linked_rows = rows.loc[
                (rows["crmSystem"] == "SALESFORCE")
                & rows["id"].astype("string").str.strip().ne("")
                & rows["crmAssociationId"].astype("string").str.strip().ne("")
            ]
            for kind, fields in kinds:
                linked = linked_rows
                if stream == "contacts":
                    linked = linked_rows.loc[linked_rows["crmAssociationType"] == kind]
                logger.info("Linked %s records: %d of %d %s", kind, len(linked), len(rows), stream)
                if linked.empty:
                    continue
                mapping = {key: key for key in fields if key in linked}
                if kind == "Contact":
                    mapping.update({key: "Mailing" + key for key in address if key in linked})
                if not mapping:
                    continue
                out = linked[["id", "crmAssociationId", *mapping]].rename(
                    columns={"id": "externalId", "crmAssociationId": "Id", **mapping}
                )
                out = out.dropna(subset=list(mapping.values()), how="all")
                if out.empty:
                    continue
                changed = gs.drop_redundant(
                    out.copy(), f"{kind}_{self.flow_id}.content", self.snapshot_dir,
                    pk=["externalId"], use_csv=True,
                )
                sent = self.read_snapshot(kind)
                job_id = os.environ.get("JOB_ID")
                attempts = f"{kind}_{self.flow_id}.attempts"
                if job_id and sent is not None:
                    # The content hash advances before the target writes. An older success
                    # for this ID cannot acknowledge the latest edit after a partial failure.
                    previous = gs.read_snapshots(attempts, self.snapshot_dir)
                    if previous is not None:
                        jobs = previous.set_index("externalId")["jobId"].to_dict()
                        # A target snapshot stores JobIds as a JSON array of strings.
                        acknowledged = [
                            row.InputId not in jobs
                            or json.dumps(jobs[row.InputId]) in str(getattr(row, "JobIds", ""))
                            for row in sent.itertuples()
                        ]
                        sent = sent.loc[acknowledged]
                pending = drop_sent_records(stream, out, sent, changed)
                if job_id and not pending.empty:
                    gs.snapshot_records(
                        pending[["externalId"]].assign(jobId=job_id), attempts, self.snapshot_dir,
                        pk="externalId", use_csv=True,
                    )
                self.write_to_singer(pending, kind)

    def _handle_accounts_write(self) -> None:
        """
        Write CBX1 accounts to the Salesforce ``Account`` object.

        Mirrors the HubSpot accounts path: map CBX1 -> Salesforce field names, dedupe against
        the sent snapshot (re-including records whose content changed since the last sync), and
        emit the Salesforce ``Account`` stream. The target connector creates/updates the SF
        Account and records the ``InputId`` (CBX1 account id) -> ``RemoteId`` (SF Account Id)
        snapshot that ``_handle_contacts_write`` uses to attach Contacts to their Account.

        Opt-in: skipped gracefully when the flow has no ``accounts/Account`` mapping.
        """
        # Connector-keyed mapping; the CBX1 ``accounts`` target maps to the SF ``Account`` object.
        mapping_by_connector = self.build_connector_mapping()

        if "Account" not in mapping_by_connector:
            logger.info("No Account mapping configured for this flow, skipping accounts write")
            return

        accounts_df = self.get_stream_data("accounts")
        if accounts_df is None or accounts_df.empty:
            logger.info("No account records to write")
            return

        logger.info("Processing accounts for Salesforce")

        # Apply field mapping (CBX1 -> Salesforce names); map_stream_data also adds externalId
        # from the source `id` and keeps only mapped columns.
        _, df_out = map_stream_data(accounts_df, "Account", mapping_by_connector)

        # drop_sent_records / snapshots require externalId (egestion maps id -> externalId);
        # guard defensively against a misconfigured mapping.
        if "externalId" not in df_out.columns:
            df_out["externalId"] = df_out["id"] if "id" in df_out.columns else None

        # Dedupe against previously sent accounts, re-including any whose content changed since
        # the last sync. (externalId-only dedup would make the path write-once and silently
        # swallow CBX1 field updates — same fix as the HubSpot accounts path.)
        snapshot_name = f"Account_{self.flow_id}"
        sent_accounts = gs.read_snapshots(snapshot_name, self.snapshot_dir)
        changed_accounts = gs.drop_redundant(
            df_out.copy(),
            f"{snapshot_name}.content",
            self.snapshot_dir,
            pk=["externalId"],
            use_csv=True,
        )
        df_out = drop_sent_records("accounts", df_out, sent_accounts, changed_accounts)

        self.write_to_singer(df_out, "Account")
        logger.info(f"Processed {len(df_out)} Account records")

    def _handle_contacts_write(self) -> None:
        """
        Handle contacts write with Salesforce-specific Contact/Lead split.
        
        This method implements the business logic to split contacts into:
        - Contacts: Records with existing account associations
        - Leads: Records without account associations
        
        Args:
            mapping: Field mapping configuration
        """
        logger.info("Processing contacts with Contact/Lead split for Salesforce")
        
        # A missing/empty accounts snapshot must not block contacts: with
        # dynamic_contact_mapping on, accountless contacts route to Lead instead.
        sent_accounts = self.read_snapshot(self.stream_name_mapping.get('accounts', 'Account'))
        if sent_accounts is None or sent_accounts.empty:
            logger.info(
                "No accounts sent yet; proceeding with contacts "
                "(accountless contacts route to Lead when dynamic_contact_mapping is enabled)"
            )
            sent_accounts = pd.DataFrame(columns=["AccountId", "RemoteAccountId"])
        else:
            # Prepare account data for joining
            sent_accounts = sent_accounts.rename(
                columns={"InputId": "AccountId", "RemoteId": "RemoteAccountId"}
            )
            sent_accounts = sent_accounts[sent_accounts["RemoteAccountId"].notna()]
        
        # Get contact data
        contacts_df = self.get_stream_data("contacts")
        leads_df = None
        
        # Split contacts based on account association if configured
        if self.target_config.get("dynamic_contact_mapping"):
            logger.info("Applying dynamic contact mapping (Contact/Lead split)")
            # Egestion omits accountId for contacts with no account; without the column the
            # split would raise. Treat a missing column as "no account" so they route to Lead.
            if contacts_df is not None and not contacts_df.empty and "accountId" not in contacts_df.columns:
                contacts_df["accountId"] = None

            # Hold back contacts whose account exists in CBX1 but hasn't synced to Salesforce
            # yet. Otherwise they'd be written as Leads now and then duplicated as Contacts once
            # the account lands (the account snapshot is populated by an account write). Records
            # with no accountId at all are genuinely accountless and still become Leads.
            if contacts_df is not None and not contacts_df.empty:
                synced_account_ids = (
                    set(sent_accounts["AccountId"]) if not sent_accounts.empty else set()
                )
                has_account = contacts_df["accountId"].notna() & (
                    contacts_df["accountId"].astype(str).str.strip() != ""
                )
                pending = has_account & ~contacts_df["accountId"].isin(synced_account_ids)
                pending_count = int(pending.sum())
                if pending_count:
                    logger.info(
                        "Holding %d contact(s) whose account has not synced to Salesforce yet; "
                        "they will sync as Contacts once the account lands",
                        pending_count,
                    )
                    contacts_df = contacts_df[~pending].copy()

            contacts_df, leads_df = split_contacts_by_account(contacts_df, sent_accounts)

        # Connector-keyed mapping so Contact and Lead keep distinct field maps
        # (build_write_mapping collapses both onto the `contacts` target).
        mapping_by_connector = self.build_connector_mapping()

        # Process both Contact and Lead streams
        for sfdc_stream in ["Contact", "Lead"]:
            if sfdc_stream not in mapping_by_connector:
                logger.info(f"No mapping configured for {sfdc_stream}, skipping")
                continue
            self._process_contact_stream(
                sfdc_stream, contacts_df, leads_df, sent_accounts, mapping_by_connector
            )
    
    def _process_contact_stream(
        self,
        stream_type: str,
        contacts_df: Optional[pd.DataFrame],
        leads_df: Optional[pd.DataFrame],
        sent_accounts: pd.DataFrame,
        mapping_by_connector: Dict,
    ) -> None:
        """
        Process a specific contact stream (Contact or Lead).
        
        Args:
            stream_type: Either "Contact" or "Lead"
            contacts_df: DataFrame containing contact records
            leads_df: DataFrame containing lead records
            sent_accounts: DataFrame of previously sent accounts
            mapping: Field mapping configuration
        """
        # Get the appropriate data for this stream type
        df = get_contact_data(self.connector_id, stream_type, contacts_df, leads_df)
        if df is None or df.empty:
            logger.info(f"No data for {stream_type}, skipping")
            return

        if stream_type not in mapping_by_connector:
            logger.warning(f"No mapping found for {stream_type}, skipping")
            return

        # Apply field mapping (CBX1 -> Salesforce field names) using this object's map
        stream_columns, df = map_stream_data(df, stream_type, mapping_by_connector)
        new_data = df.copy()

        # Create snapshot for tracking (keyed by Salesforce object: Contact / Lead)
        snap = self.write_snapshot(df, stream_type)
        if "hash" in snap.columns:
            snap = snap.drop(columns=["hash"])

        # For Contacts (not Leads), attach the Salesforce account id. Left-join so a Contact
        # whose account hasn't synced isn't silently dropped.
        if stream_type == "Contact" and "AccountId" in snap.columns and not sent_accounts.empty:
            snap = snap.merge(sent_accounts, on="AccountId", how="left")
            snap = snap.rename(
                columns={"AccountId": "InputAccountId", "RemoteAccountId": "AccountId"}
            )

        # Prepare final output
        available = [c for c in set(stream_columns) if c in snap.columns]
        df_out = snap[available].copy()

        # Salesforce requires Company on Leads, but the contact carries no company name.
        # Interim: derive a placeholder Company from the email domain so Lead writes aren't
        # rejected. Leads only (Contacts don't require Company).
        if stream_type == "Lead" and "Email" in df_out.columns:
            df_out["Company"] = df_out["Email"].apply(self._company_from_email)

        # Filter out already sent records (snapshot keyed by Salesforce object)
        sent_contacts = self.read_snapshot(stream_type)
        df_out = drop_sent_records("contacts", df_out, sent_contacts, new_data)

        # Write to output (Salesforce object stream name)
        self.write_to_singer(df_out, stream_type)
        logger.info(f"Processed {len(df_out)} {stream_type} records")

    @staticmethod
    def _company_from_email(email):
        """Placeholder Company for Leads (Salesforce requires it): the email domain."""
        if not isinstance(email, str) or "@" not in email:
            return None
        domain = email.split("@")[-1].strip().lower()
        return domain or None

    def handle_read(self) -> None:
        # Read mappings live in Different. The tenant block still controls outbound writes.
        streams = set(self.list_available_streams())
        if self.mapping_for_flow:
            selected = {key.split("/")[-1] for key in self.mapping_for_flow}
            # Older tenant mappings cover only people and accounts. HotGlue selects the new streams.
            if selected.isdisjoint({"Opportunity", "OpportunityContactRole"}):
                selected.update({"Opportunity", "OpportunityContactRole"})
            streams.intersection_update(selected | {"User", "CurrencyType", "DatedConversionRate"})
        if "Account" in streams:
            self._write_read_output(self._process_read_stream("Account", "accounts"), "accounts")

        people = [
            self._process_read_stream(stream, "contacts")
            for stream in ("Contact", "Lead") if stream in streams
        ]
        people = [frame for frame in people if not frame.empty]
        if people:
            self._write_read_output(self._resolve_people(pd.concat(people, ignore_index=True)), "contacts")

        lookups = {}
        for stream, fields in (
            ("User", ["Name", "Email"]),
            ("CurrencyType", ["IsoCode", "ConversionRate"]),
            ("DatedConversionRate", ["IsoCode", "ConversionRate", "StartDate", "NextStartDate"]),
        ):
            # A changed Opportunity can arrive long after its owner or exchange rate.
            key = f"salesforce_{stream}_{self.flow_id}"
            if stream in streams:
                lookup = self._deal_rows(stream)
                if not lookup.empty:
                    lookups[stream] = gs.snapshot_records(
                        lookup.reindex(columns=["Id", *fields]), key, self.snapshot_dir, pk="Id", use_csv=True
                    )
            if "Opportunity" in streams and stream not in lookups:
                lookups[stream] = gs.read_snapshots(key, self.snapshot_dir)
        if "Opportunity" in streams:
            self._read_opportunities(self._deal_rows("Opportunity"), lookups)
        if "OpportunityContactRole" in streams:
            self._read_contact_roles(self._deal_rows("OpportunityContactRole"))

    def _deal_rows(self, stream: str) -> pd.DataFrame:
        rows = self.get_stream_data(stream).copy()
        if rows.empty:
            return rows
        if "Id" not in rows or rows["Id"].fillna("").astype(str).str.strip().eq("").any():
            raise ValueError(f"Salesforce {stream} missing Id")
        for key in ("IsClosed", "IsWon", "IsDeleted", "IsPrimary"):
            if key in rows:
                rows[key] = rows[key].map(lambda v: v.lower() == "true" if isinstance(v, str) else v)
        if "SystemModstamp" in rows:
            rows = rows.sort_values("SystemModstamp", kind="stable", na_position="first")
        return rows.drop_duplicates("Id", keep="last").copy()

    @staticmethod
    def _company_amounts(rows, currencies, dated):
        rates = {} if currencies is None else currencies.set_index("IsoCode")["ConversionRate"].to_dict()
        periods = {}
        if dated is not None:
            for row in dated.itertuples():
                periods.setdefault(row.IsoCode, []).append(row)

        def convert(row):
            amount, code = row["Amount"], row["CurrencyIsoCode"]
            if pd.isna(amount) or pd.isna(code):
                return None
            rate = rates.get(code)
            close = str(row.get("CloseDate", ""))[:10]
            for period in periods.get(code, []):
                if str(period.StartDate)[:10] <= close and (
                    pd.isna(period.NextStartDate) or close < str(period.NextStartDate)[:10]
                ):
                    rate = period.ConversionRate
                    break
            if pd.isna(rate) or float(rate) <= 0:
                raise ValueError(f"Salesforce Opportunity missing conversion rate for {code}")
            return format(Decimal(str(amount)) / Decimal(str(rate)), "f")

        return rows.apply(convert, axis=1)

    def _read_opportunities(self, rows: pd.DataFrame, lookups: Dict) -> None:
        if rows.empty:
            return
        for field in ("CreatedDate", "LastModifiedDate", "CloseDate"):
            if field in rows:
                rows[field] = rows[field].map(self._iso_date)
        owners = lookups["User"]
        if "OwnerId" in rows and owners is not None and not owners.empty:
            owners = owners.set_index("Id")
            rows["crmOwnerName"] = rows["OwnerId"].map(owners["Name"])
            rows["crmOwnerEmail"] = rows["OwnerId"].map(owners["Email"])
        if "CurrencyIsoCode" in rows and "Amount" in rows:
            rows["AmountInCompanyCurrency"] = self._company_amounts(
                rows, lookups["CurrencyType"], lookups["DatedConversionRate"]
            )
        if "IsClosed" in rows and "IsWon" in rows:
            rows["IsLost"] = rows["IsClosed"].astype("boolean") & ~rows["IsWon"].astype("boolean")
        self._write_read_output(self._wrap_records_with_metadata(
            rows, "deals", source="SALESFORCE", id_field="Id", lookup_field="Id"
        ), "deals")
        if "AccountId" not in rows:
            return
        # An Opportunity has one account slot. Keying on the account would leave a
        # second primary link behind whenever the opportunity moves to a new account.
        links = pd.DataFrame({
            "lookupKey": "salesforce:account:" + rows["Id"],
            "from_id": rows["Id"],
            "to_id": rows["AccountId"],
            "isPrimary": True,
            "IsDeleted": rows["AccountId"].fillna("").astype(str).str.strip().eq(""),
        })
        self._write_deal_links(links, "associations_deals_companies")

    @staticmethod
    def _iso_date(value):
        if pd.isna(value):
            return None
        if isinstance(value, date):
            return value.isoformat()
        return re.sub(r"([+-]\d{2})(\d{2})$", r"\1:\2", str(value))

    def _read_contact_roles(self, roles: pd.DataFrame) -> None:
        if roles.empty:
            return
        deleted = roles.get("IsDeleted", pd.Series(False, index=roles.index)).eq(True).fillna(False)
        active = roles.loc[~deleted]
        for key in ("OpportunityId", "ContactId"):
            if not active.empty and (key not in active or active[key].fillna("").astype(str).str.strip().eq("").any()):
                raise ValueError(f"Salesforce OpportunityContactRole missing {key}")
        # A role can change contacts, and its deletion delta may carry only the role Id.
        links = pd.DataFrame({
            "lookupKey": "salesforce:role:" + roles["Id"],
            "from_id": roles.get("OpportunityId"),
            "to_id": roles.get("ContactId"),
            "isPrimary": roles.get("IsPrimary"),
            "roleLabel": roles.get("Role"),
            "IsDeleted": deleted,
        })
        self._write_deal_links(links, "associations_deals_contacts")

    def _write_deal_links(self, links: pd.DataFrame, stream: str) -> None:
        self._write_read_output(self._wrap_records_with_metadata(
            links, stream, source="SALESFORCE", id_field="lookupKey", lookup_field="lookupKey"
        ), stream)

    @staticmethod
    def _collect_lead_conversions(people: pd.DataFrame) -> list:
        links = []
        unlinked_count = 0
        for index, row in people["data"].items():
            if row["salesforceObject"] != "Lead":
                continue
            contact_id = row.get("ConvertedContactId")
            if isinstance(contact_id, str) and contact_id.strip():
                links.append((index, row, contact_id))
            elif row.get("IsConverted"):
                if "ConvertedContactId" not in row:
                    raise ValueError("Converted Salesforce Lead is missing ConvertedContactId")
                # A converted Lead's old email may now belong to someone else.
                row["salesforceIdentityConflict"] = True
                people.at[index, "lookupKey"] = row["Id"]
                unlinked_count += 1
        if unlinked_count:
            logger.warning(
                "Reporting %d converted Lead(s) without ConvertedContactId as identity conflicts", unlinked_count
            )
        return links

    def _resolve_people(self, people: pd.DataFrame) -> pd.DataFrame:
        if people.empty:
            return people

        if people["sourceRecordId"].fillna("").astype(str).str.strip().eq("").any():
            raise ValueError("Salesforce person is missing Id")
        # Prefer the Contact's fields. A delta can also contain only converted Leads.
        contacts = {row["Id"]: row for row in people["data"] if row["salesforceObject"] == "Contact"}
        converted = []
        aliases = {}
        for index, row, contact_id in self._collect_lead_conversions(people):
            contact = contacts.setdefault(contact_id, row)
            aliases.setdefault(contact_id, set()).add(row["Id"])
            if row.get("HasOptedOutOfEmail"):
                contact["HasOptedOutOfEmail"] = True
            if contact is not row:
                converted.append(index)
        owners = {}
        for contact_id, ids in aliases.items():
            contacts[contact_id]["salesforceLeadIds"] = sorted(ids)
            for lead_id in ids:
                owner = owners.setdefault(lead_id, contact_id)
                if owner != contact_id:
                    contacts[owner]["salesforceIdentityConflict"] = True
                    contacts[contact_id]["salesforceIdentityConflict"] = True

        people = people.drop(index=converted)
        # Mark conflicts before target batching. Each failed row needs a distinct
        # lookup key so the target can report the correct Salesforce ID for retry.
        conflicts = people["lookupKey"].duplicated(keep=False) | people["data"].map(
            lambda row: row.get("salesforceIdentityConflict", False)
        )
        for row in people.loc[conflicts, "data"]:
            row["salesforceIdentityConflict"] = True
        people.loc[conflicts, "lookupKey"] = people.loc[conflicts, "sourceRecordId"]
        return people

    def _process_read_stream(self, stream: str, output_stream: str) -> pd.DataFrame:
        """
        Process a single Salesforce connector stream for the read (CRM -> CBX1) path.

        Mirrors the HubSpot read path: enrich + wrap with RAW Salesforce field names; the
        backend owns SF->CBX1 field mapping. The only field we synthesise here is `domain`
        (Salesforce has no domain field where HubSpot companies do), because the account
        lookupKey requires it.

        Args:
            stream: Salesforce connector stream name (e.g. "Account", "Contact", "Lead")
            output_stream: CBX1 target stream the records belong to ("accounts"/"contacts")
        """
        logger.info(f"Processing read stream: {stream} -> {output_stream}")

        stream_data = self.get_stream_data(stream)

        for field in ("IsDeleted", "IsConverted", "HasOptedOutOfEmail"):
            if field in stream_data:
                stream_data[field] = stream_data[field].map(lambda value: value.lower() == "true" if isinstance(value, str) else value)

        # Drop Salesforce soft-deleted records (parallels HubSpot's archived filter)
        stream_data = self._filter_deleted_records(stream_data)

        if output_stream == "accounts":
            # Salesforce has no domain field; synthesise one from Website for the lookupKey.
            stream_data = self._derive_domain_from_website(stream_data)
            lookup_field = "domain"
        else:
            stream_data = self._update_contact_account_ids(stream_data)
            stream_data = stream_data.copy()
            stream_data["salesforceObject"] = stream
            if "Email" in stream_data:
                stream_data["Email"] = stream_data["Email"].astype("string").str.strip().str.lower()
            lookup_field = "Email"

        # Normalise any dot-notation fields into nested objects
        stream_data = transform_dot_notation_to_nested(stream_data)

        # Wrap for cbx1-target; raw Salesforce field names stay inside `data` for the backend to map.
        return self._wrap_records_with_metadata(
            stream_data, output_stream, source="SALESFORCE", id_field="Id", lookup_field=lookup_field
        )

    def _filter_deleted_records(self, df: pd.DataFrame) -> pd.DataFrame:
        """Remove Salesforce soft-deleted records (IsDeleted == true)."""
        if df is None or df.empty or "IsDeleted" not in df.columns:
            return df
        mask = df["IsDeleted"].fillna(False).astype(bool)
        removed = int(mask.sum())
        if removed:
            logger.info("Salesforce read: skipped %d IsDeleted record(s)", removed)
        return df.loc[~mask].copy()
    
    def _derive_domain_from_website(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Derive a clean `domain` from the raw Salesforce `Website` field.

        Salesforce Accounts have no domain field, only Website (e.g. "http://edgecomm.com",
        "www.burlington.com"). CBX1 matches accounts by domain, so we normalise Website into
        a bare host ("edgecomm.com", "burlington.com") and add it as `domain`, leaving the
        raw Website in place for the backend mapping.
        """
        import re

        if df is None or df.empty:
            return df
        if "Website" not in df.columns:
            # `domain` is the account lookupKey and is derived solely from Website. If the
            # tap catalog omits Website we can derive no domain, and every Account would be
            # silently dropped downstream. Fail loudly — this is a catalog misconfiguration.
            raise ValueError(
                "Salesforce Account read: 'Website' is absent from the tap catalog, so no "
                "'domain' lookupKey can be derived and every Account would be dropped. Add "
                "'Website' to the Salesforce tap catalog."
            )

        def _clean(value):
            if pd.isna(value):
                return None
            host = str(value).strip()
            if not host:
                return None
            host = re.sub(r"^https?://", "", host, flags=re.IGNORECASE)
            host = host.split("/")[0].split("?")[0]
            if host.lower().startswith("www."):
                host = host[4:]
            return host.lower() or None

        df = df.copy()
        df["domain"] = df["Website"].apply(_clean)
        return df

    def _update_contact_account_ids(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Update Contact/Lead account IDs with CBX1 account IDs.

        Args:
            df: Contact or Lead DataFrame with a Salesforce AccountId field

        Returns:
            DataFrame with updated account IDs
        """
        # Resolve the raw Salesforce AccountId -> CBX1 account id via the accounts
        # snapshot, exposed as `accountId`; the raw AccountId is left untouched.
        if df is None or df.empty or "AccountId" not in df.columns:
            return df

        account_snapshots = self.read_snapshot("Account")
        if account_snapshots is None or account_snapshots.empty:
            return df

        acc = account_snapshots.rename(
            columns={"InputId": "cbx1_account_id", "RemoteId": "salesforce_account_id"}
        ).copy()

        df = df.copy()
        df["_sf_account_id"] = df["AccountId"].astype(str)
        acc["salesforce_account_id"] = acc["salesforce_account_id"].astype(str)

        df = df.merge(
            acc[["salesforce_account_id", "cbx1_account_id"]],
            left_on="_sf_account_id",
            right_on="salesforce_account_id",
            how="left",
        )
        df["accountId"] = df["cbx1_account_id"]
        df = df.drop(
            columns=["_sf_account_id", "salesforce_account_id", "cbx1_account_id"], errors="ignore"
        )
        return df
    
    def _write_read_output(self, df: pd.DataFrame, stream_name: str) -> None:
        """
        Write the processed data for read operation.
        
        Args:
            df: DataFrame to write
            stream_name: Name of the output stream
        """
        schema = None
        if stream_name != "accounts" and not df.empty:
            # GlueStick infers nested fields from the first row only. A deleted
            # role or a Contact can lack fields present on later rows.
            sample = df.iloc[0].to_dict()
            fields = {}
            for row in df["data"]:
                for key, value in row.items():
                    if fields.get(key) is None:
                        fields[key] = value
            sample["data"] = fields
            schema = gs.to_singer_schema(sample)
        self.write_to_singer(df, stream_name, schema=schema)
        logger.info(f"Wrote {len(df)} records for read stream: {stream_name}")

    def _wrap_records_with_metadata(
        self,
        df: pd.DataFrame,
        stream: str,
        source: str,
        lookup_field: Optional[str] = None,
        id_field: Optional[str] = None,
    ) -> pd.DataFrame:
        """
        Wrap each flat record into the cbx1-target envelope
        {data, sourceRecordId, source, lookupKey}. Individual records whose
        lookupKey value is null/empty are dropped so the backend can always
        match; a missing id or lookup *column* (the tap catalog omitted the
        field entirely) raises, rather than silently emptying the stream.

        lookup_field defaults to ``email`` for contact/lead streams and
        ``domain`` otherwise; id_field defaults to ``id``/``Id``.
        """
        if df is None or df.empty:
            return df

        stream_lower = stream.lower()
        if lookup_field is None:
            lookup_field = (
                "email"
                if ("contact" in stream_lower or "lead" in stream_lower)
                else "domain"
            )

        if id_field is not None:
            id_col = id_field if id_field in df.columns else None
        else:
            id_col = "id" if "id" in df.columns else ("Id" if "Id" in df.columns else None)
        # A missing id or lookup column means the tap catalog omitted a field every record
        # needs to be matched in CBX1. Returning empty here would silently drop the whole
        # stream while still reporting success, so fail loudly — by this point the frame is
        # non-empty (genuinely empty frames returned above), so this is a misconfiguration.
        if id_col is None:
            raise ValueError(
                f"Cannot wrap '{stream}' records: id field "
                f"'{id_field or 'id/Id'}' is absent from the tap catalog."
            )
        if lookup_field not in df.columns:
            raise ValueError(
                f"Cannot wrap '{stream}' records: lookup field '{lookup_field}' is absent "
                f"from the tap catalog. It is required to match records in CBX1."
            )

        initial = len(df)
        # Filter first, then copy only the kept subset (avoids copying the full frame).
        df = df[df[lookup_field].notna() & (df[lookup_field].astype(str).str.strip() != "")].copy()
        dropped = initial - len(df)
        if dropped:
            logger.info(
                "Filtered %d '%s' record(s) with null/empty %s", dropped, stream, lookup_field
            )
        if df.empty:
            return df

        df = df.replace({pd.NaT: None})
        records = df.to_dict(orient="records")
        wrapped = [
            {
                "data": {**self._clean_record_for_serialization(rec), "source": source},
                "sourceRecordId": rec.get(id_col),
                "source": source,
                "lookupKey": rec.get(lookup_field),
            }
            for rec in records
        ]
        logger.info("Wrapped %d '%s' records with source='%s'", len(wrapped), stream, source)
        return pd.DataFrame(wrapped)

    def _clean_record_for_serialization(self, obj):
        """Recursively convert pandas NaT/NA to None so records JSON-serialize cleanly."""
        if isinstance(obj, dict):
            return {k: self._clean_record_for_serialization(v) for k, v in obj.items()}
        if isinstance(obj, list):
            return [self._clean_record_for_serialization(item) for item in obj]
        try:
            if pd.isna(obj):
                return None
        except (ValueError, TypeError):
            pass
        return obj
