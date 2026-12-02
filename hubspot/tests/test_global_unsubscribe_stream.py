"""Tests for the HubSpot "unsubscribe from all email" write path.

Run via pytest:  pytest hubspot/tests/test_global_unsubscribe_stream.py
"""

import os
import sys

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import hubspot_handler  # noqa: E402
from hubspot_handler import HubSpotHandler  # noqa: E402


def _written_stream_names(monkeypatch, contacts):
    handler = HubSpotHandler.__new__(HubSpotHandler)
    handler.output_dir = "unused"
    written = []
    monkeypatch.setattr(
        hubspot_handler.gs,
        "to_singer",
        lambda df, stream_name, output_dir, allow_objects=False: written.append(
            stream_name
        ),
    )
    handler._handle_global_unsubscribe(pd.DataFrame(contacts))
    return written


def test_unsubscribed_contact_goes_to_the_dated_unsubscribe_all_address(monkeypatch):
    written = _written_stream_names(
        monkeypatch,
        [
            {"email": "maya.iyer@example.com", "globalUnsubscribe": True},
            {"email": "kept.subscribed@example.com", "globalUnsubscribe": False},
        ],
    )

    assert written == [
        "communication-preferences/2026-09/statuses/maya.iyer%40example.com/unsubscribe-all?channel=EMAIL"
    ]


def test_email_with_a_slash_stays_one_path_segment(monkeypatch):
    written = _written_stream_names(
        monkeypatch,
        [{"email": "nandita/borkakoti@example.co.uk", "globalUnsubscribe": "true"}],
    )

    assert written == [
        "communication-preferences/2026-09/statuses/nandita%2Fborkakoti%40example.co.uk/unsubscribe-all?channel=EMAIL"
    ]
